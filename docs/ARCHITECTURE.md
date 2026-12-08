# TelcoPay Lakehouse: Architecture Deep Dive

> **5-Source Financial & Telecom Clearing Lakehouse**  
> *Double-Entry Ledger, Cryptographic Audit DMZ, Zero-JVM Parquet Snapshots, Near-Real-Time (NRT) Hot ODS (`ods.*`), Point-in-Time `[effective_from, effective_to)` SCD Type 2, and 6-Leg Kappa + EOD Conservation on ClickHouse & Dagster.*
>
> **Plain-English Overview**: Data moves top-to-bottom from operational systems (`Zone 1`) through immutable staging (`Zone 2`), point-in-time price and contract matching (`Zone 3`), automated anomaly isolation (`Zone 4`), star-schema reporting marts (`Zone 5`), and daily bank/carrier conservation proofs (`Zone 6`).
>
> **New to the project?** Read [`CONTEXT_AND_DECISION_MAKING.md`](CONTEXT_AND_DECISION_MAKING.md) first for the business story, why `TelcoPay` and `VoucherHub` run on two different clocks, and the 6 main architectural trade-offs.

---

## 1. Six-Zone Semantic Topology

```mermaid
flowchart TD
    subgraph Z1 ["Zone 1: 1_ingestion"]
        S1["source_1_telcopay_oltp_cdc<br/>source_1_ledger_postings_cdc<br/>ods_live_transactions (Hot ODS 7-Day TTL)"]
        S2["source_2_master_api_sync<br/>telcopay_bronze_lookups"]
        S3["source_3_coretelco_biller_sftp"]
        S4["source_4_bank_mutations_bnv_fcsb"]
        S5["source_5_voucherhub_csv"]
    end

    subgraph Z2 ["Zone 2: 2_bronze_staging"]
        B["stg_transactions | stg_voucherhub_transactions<br/>stg_master_data | stg_biller_settlement<br/>stg_bank_mutations | stg_ledger_postings | stg_lookups<br/>(Versioned Parquet Snapshots on S3/GCS + Atomic Staging Reload into ClickHouse MergeTree: 31-Day Retention)"]
    end

    subgraph Z3 ["Zone 3: 3_silver_cleansing"]
        SIL["int_transactions_enriched<br/>(Closed-Open [effective_from, effective_to) Join + 1970-01-01 Bootstrap + 6-Level Waterfall)"]
    end

    subgraph Z4 ["Zone 4: 4_quarantine_dlq"]
        Q["input_failures (Gate 1)<br/>transformation_failures (Gate 2)<br/>observability_gate (Z-Score)<br/>(Time-Travel Self-Healing DLQ)"]
    end

    subgraph Z5 ["Zone 5: 5_gold_marts"]
        G["dim_product | dim_organization | dim_time<br/>fact_transactions | gold_daily_revenue<br/>gold_monthly_product_summary"]
    end

    subgraph Z6 ["Zone 6: 6_reconciliation_audit"]
        R["audit_eod_reconciliation | audit_eod_latest<br/>gold_reconciliation_summary | ods_to_gold_parity_check<br/>(6-Leg Financial Conservation Engine)"]
    end

    Z1 --> Z2
    Z2 --> Z3
    Z2 --> Z4
    Z3 --> Z4
    Z3 --> Z5
    Z2 --> Z6
    Z5 --> Z6
```

### Zone-by-Zone Cheat Sheet

| Zone | Pipeline Stage | Key Models / Tables | What It Guarantees |
| :--- | :--- | :--- | :--- |
| **Zone 1** | Multi-Modal Ingestion (`1_ingestion`) | PostgreSQL OLTP, FastAPI Master (`:8001`), SFTP, Bank CSVs, `ods.*` | Captures all 5 heterogeneous feeds plus `< 2s` Hot ODS streaming visibility. |
| **Zone 2** | Bronze Archive & Staging (`2_bronze_staging`) | `raw.*`, `staging.stg_*`, GCS/MinIO Parquet snapshots | Atomic partition/table reloads (`31`-day retention) and deterministic dedup (`argMax`). |
| **Zone 3** | Silver Enrichment (`3_silver_cleansing`) | `silver.int_transactions_enriched` | Point-in-time SCD2 pricing via `[effective_from, effective_to)` joins and 6-level waterfall. |
| **Zone 4** | Quarantine DLQ (`4_quarantine_dlq`) | `quarantine.input_failures`, `transformation_failures`, `dlq_replay_queue` | Isolates dirty payloads or unmapped SKUs/partners without halting healthy settlements. |
| **Zone 5** | Gold Star Schema (`5_gold_marts`) | `dim_product`, `dim_organization`, `dim_time`, `fact_transactions`, marts | Tax-adjusted (`INPPN` / `EXPPN`) revenue/COGS/margin marts partitioned by month. |
| **Zone 6** | 6-Leg Financial Audit (`6_reconciliation_audit`) | `audit_eod_reconciliation`, `audit_eod_latest`, `ods_to_gold_parity_check` | Verifies `0.00 IDR` variance across Ledger, Gold, Carrier, Banks, Topups, and Hot ODS. |

---

## 2. Medallion & Ledger Specifications

### Upstream Financial Core (`ledger/`)
- **PostgreSQL Double-Entry Ledger (`001` to `003`)**: Enforces `SUM(DEBIT) == SUM(CREDIT)` on every journal entry via deferred constraint triggers, blocks `UPDATE`/`DELETE` via immutability triggers, and seals every journal into `public.security_audit_events` (`audit_dmz.sealed_journal_chain`) using **RFC 8785 JCS**, **SHA-256**, and **Ed25519**.
- **Enterprise SCD Type 2 Master Data (`004` to `006`)**: Stores versioned `master_products` and `master_partner_contracts` with `valid_from`, `valid_to`, `is_current`, and `version_num`.

### Bronze Layer (`raw.*` & Versioned Parquet Storage)
- **Zero-JVM Storage Engine (`dlt_ingest/iceberg_catalog.py`)**: Commits raw drops into ACID transactional snapshots backed by PyIceberg and a PostgreSQL SQL catalog (`iceberg_catalog` schema) with ZSTD-compressed Parquet files on GCS or MinIO. Retains `31` days of snapshots (`expire_old_iceberg_snapshots`).
- **Deterministic Deduplication (`G-03`)**: Uses `argMax(col, tuple(s.record_revision, s._loaded_at))` on revisioned transaction streams (`stg_transactions`, `stg_voucherhub_transactions`) and `argMax(col, s._loaded_at)` on append-only staging feeds (`anyLast()` is strictly prohibited).
- **Multi-Format Parsing**: `stg_biller_settlement` parses semicolon-delimited `CoreTelco` SFTP drops; `stg_bank_mutations` normalizes Indonesian `BNV` formatting (`15.000.000,00`) and English `FCSB` MCM CSVs into a unified schema.

### Silver Layer (`silver.int_transactions_enriched`)
- **Dual-Aggregator Union**: Combines `TELCOPAY` (`stg_transactions`) and `VOUCHERHUB` (`stg_voucherhub_transactions`) on a unified transaction grain.
- **Closed-Open Point-in-Time Join**: Joins each transaction timestamp via `effective_from <= transaction_timestamp AND transaction_timestamp < effective_to`, backed by the `1970-01-01 00:00:00` Epoch Bootstrap on Version 1 records.

### Gold & Reconciliation Layers (`gold.*` & `quarantine.*`)
- **Star Schema**: `dim_product`, `dim_organization`, `dim_time`, and monthly-partitioned `fact_transactions`, rolling up to `gold_daily_revenue` and `gold_monthly_product_summary`.
- **Two-Stage Quarantine DLQ**: Gate 1 structural errors land in `quarantine.input_failures`; Gate 2 unmapped SKU/tier records surface in `quarantine.transformation_failures` with versioned snapshot lineage (`pre_heal_snapshot_id` vs. `post_heal_snapshot_id`) tracked in `quarantine.dlq_replay_queue`.
- **6-Leg Financial Conservation**: Cross-checks Ledger (`4110 + 4115` revenue, `1111 + 1112` bank cash), Gold Fact/Margin, `CoreTelco` Biller SFTP, `BNV`/`FCSB` Bank Statements, Confirmed Topup Wires, and Hot ODS Parity, halting downstream marts or ODS eviction via `reconciliation_circuit_breaker_sensor` on any discrepancy.

---

## 3. Near-Real-Time (NRT) Hot ODS Speed Layer

### Micro-Batch Architecture (`scripts/bootstrap_hot_ods.py`)
Live API traffic streams into `ods.rt_events_hot` (`ReplacingMergeTree(_ingested_at)`, 7-day TTL safety net) via `scripts/stream_ods_worker.py`, which decouples PostgreSQL commits from ClickHouse pushes (`10s` NRT HTTP timeout vs. `600s` batch default), buffers transient 15-60s blips inside a bounded in-memory FIFO queue (`BoundedODSRetryBuffer`, 20-batch cap, zero Postgres outbox IOPS), and escalates prolonged mid-day outages via debounced Discord alerts (`NRTStreamHealthTracker`). ClickHouse Materialized Views enrich incoming events in `< 15ms` using in-memory `HASHED()` dictionaries (`ods.dict_active_products` from `raw.catalog_products` and `ods.dict_active_partners` from `raw.partner_tiers`, refreshing every `30-60s`) into four targets:

- **`ods.live_transactions`**: Valid live transactions immediately queryable by operations.
- **`ods.live_quarantine_dlq`**: Near-real-time (NRT) isolated structural or dimensional anomalies.
- **`ods.live_minute_pulse`**: 1-minute tumbling aggregations (`SummingMergeTree`) tracking organization-level revenue, volume, and margin.
- **`ods.live_partner_burn_pulse`**: 1-minute per-partner and per-biller burn aggregations (`SummingMergeTree`, 7-day TTL) paired with periodic O(1) balance snapshots (`ods.live_balance_snapshots` synced every `60s` from PostgreSQL `public.partner_balances` via migration `007` and biller floats `1130`/`1131` in `public.account_balances`, zero `postings` scans).

Operations queries **`ods.vw_partner_deposit_runway`** for per-partner and per-biller trailing 15-minute burn velocity (`IDR/min`), remaining balance, estimated runway minutes, and actionable status (`CRITICAL_LOW` `< 30m`, `WARNING_WIRE_NOW` `< 60m`, `HEALTHY`, `IDLE`).

Hybrid reporting reads `gold.vw_unified_transactions`, unioning `SETTLED_GOLD` rows from `gold.fact_transactions` with `LIVE_HOT_ODS` rows from `ods.live_transactions FINAL` (anti-joined on `tx_id`).

### Single-Spine Kappa EOD Compaction & Straggler Sweeper
At end of day (`00:15 D+1`), `promote_ods_to_iceberg_and_gold()` executes cleanly:
1. Flushes settled `ods.live_transactions FINAL` rows for the target date into an immutable Bronze Parquet snapshot.
2. Loads the snapshot into ClickHouse `raw.transactions` via atomic partition replacement.
3. Re-runs `dbt` transformation models (`--threads 1`).
4. Verifies **6th-Leg Parity (`ods_to_gold_parity_check`)**: enforces exact `0` row delta and `0.00 IDR` revenue variance between Hot ODS and Gold before evicting Hot ODS.
5. Deletes evicted rows from Hot ODS with watermark fencing (`SETTINGS mutations_sync = 1`).
6. Runs `sweep_late_ods_stragglers()` to capture any late-arriving prior-date rows with a `+5s` `_loaded_at` bump.

### Production Hardening Against Streaming Edge Cases
1. **Clock Skew & Midnight Stragglers**: `00:15 D+1` grace window plus automated late-straggler sweeper.
2. **Multi-Tenant Isolation**: Intraday Hot ODS streams only `TELCOPAY`; `VOUCHERHUB` joins at EOD batch, and 6th-Leg Parity isolates `organization_code = 'TELCOPAY'`.
3. **Unmerged Part Reads**: Speed-layer queries mandate `FINAL` (or `argMax`) to remain deterministic before background ClickHouse merges finish.
4. **Orchestrator Downtime Buffer**: 7-day Hot ODS TTL plus `31`-day Bronze snapshot retention prevents data loss during paused schedules.
5. **Verified Cloud Memory Footprint (`e2-medium`)**: Zero-JVM runtime executes cleanly inside a `3,830 MiB` 6-container cgroup budget on a 4 GB GCP `e2-medium` host (peaking at `760.6 MiB` live ClickHouse single-query RAM across the `2.49M`-transaction 3-day showcase with `0` OOM kills).

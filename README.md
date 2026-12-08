![TelcoPay Lakehouse - Near-Real-Time & Batch Data Lakehouse](docs/assets/telcopay_readme_header.png)

# TelcoPay Lakehouse

An open-source financial and telecom clearing data platform that keeps near-real-time (NRT) transaction analytics, historical profit margins, and corporate bank settlements balanced to the last rupiah.

**Quick Links:** [Non-Technical Background & Decisions](docs/CONTEXT_AND_DECISION_MAKING.md) | [Architecture Deep Dive](docs/ARCHITECTURE.md) | [Settlement & Math Formulas](docs/SETTLEMENT_ENGINE.md) | [Technical Series](#technical-deep-dive-series) | [Full Documentation Index](docs/README.md)

---

## What This Project Does (In 30 Seconds)

Suppose you walk into a neighborhood kiosk and pay **Rp 50,000** for a prepaid mobile phone top-up (`pulsa`). Behind that single payment, five different systems touch the money:

1. The kiosk app records your Rp 50,000 sale and writes a double-entry accounting record.
2. The product catalog looks up the active carrier price and partner commission at that exact second.
3. The mobile carrier deducts its wholesale fee in an end-of-day billing file.
4. Two corporate bank accounts (`BNV` and `FCSB`) receive cash deposits in separate CSV statements.
5. Secondary resellers (`VoucherHub`) upload their own transaction spreadsheet the next morning.

In many data pipelines, delayed spreadsheets, broken CSV rows, or mid-month price edits quietly skew revenue numbers. **TelcoPay Lakehouse** ties all five sources together so operators see live sales within seconds, corrupt rows get isolated for repair without halting healthy orders, and finance teams prove every night that `total sales = carrier fees + partner fees + net profit` with `0.00 IDR` unaccounted for.

### At a Glance

| Question | What TelcoPay Lakehouse Does | Engineering Component |
| :--- | :--- | :--- |
| **Is the money safe from tampering?** | Locks every accounting entry so debits equal credits and signs each row with a cryptographic seal (`Ed25519`). | PostgreSQL Double-Entry Ledger + `audit_dmz` |
| **How fast do numbers appear?** | Streams live sales into a speed layer for sub-minute monitoring while slower bank/reseller files arrive later. | Near-Real-Time (NRT) Hot ODS (`ods.*`) + ClickHouse |
| **What happens to broken rows?** | Sends malformed rows or unknown product codes to a Quarantine queue instead of failing the daily batch. | Two-Stage Split-Horizon DLQ (`input_failures`, `transformation_failures`) |
| **What if prices change mid-month?** | Matches every order to the exact price and contract rule active at the transaction timestamp. | Closed-open `[effective_from, effective_to)` temporal joins (`1970-01-01` Epoch anchor) |
| **How do finance teams trust the totals?** | Runs an automated multi-leg End-of-Day check comparing core ledger, wholesale billing, bank deposits, and reseller totals. | 6-Zone Dagster + 5-Leg Settlement Engine |

---

## The Business Problem: Two Different Clocks

A telecom payment aggregator cannot wait until tomorrow morning to track transaction volume, yet it cannot finalize daily profit until external carrier bills and bank statements arrive overnight. TelcoPay solves this with a speed layer for immediate visibility and a governed warehouse layer that compacts and reconciles every source at End of Day (`EOD`):

![TelcoPay Lakehouse - Two Different Clocks Architecture](docs/assets/two_clocks_architecture.svg)

<details>
<summary>Technical Deep Dive: 6-Zone Architecture & Repository Map</summary>

1. **Zone 1 (`1_ingestion`)**: Multi-modal ingest from PostgreSQL OLTP & Double-Entry Ledger (`ledger/`, migrations `001` to `007` including O(1) `public.partner_balances`), FastAPI SCD2 Master Service (`generator/simulators/master_api_service.py`), CoreTelco SFTP CSVs, BNV/FCSB bank CSVs, and VoucherHub CSVs, alongside resilient NRT Hot ODS streaming (`scripts/stream_ods_worker.py` with `10s` HTTP timeouts, bounded in-memory blip replay, mid-day outage escalation, and per-partner deposit runway snapshots).
2. **Zone 2 (`2_bronze_staging`)**: Zero-JVM Apache Iceberg Bronze catalog (`dlt_ingest/iceberg_catalog.py`) synced atomically into ClickHouse MergeTree staging (`stg_transactions`, `stg_voucherhub_transactions`, `stg_master_data`, `stg_biller_settlement`, `stg_bank_mutations`, `stg_ledger_postings`, `stg_lookups`).
3. **Zone 3 (`3_silver_cleansing`)**: `int_transactions_enriched.sql` resolves closed-open `[effective_from, effective_to)` point-in-time pricing (`1970-01-01` epoch bootstrap guard for Version 1 rows) and applies a 6-level commercial tier resolution waterfall.
4. **Zone 4 (`4_quarantine_dlq`)**: Gate 1 catches parse/schema errors and Gate 2 isolates business rule/referential anomalies into ClickHouse DLQ tables for inspection and deterministic replay in `telcopay_orchestration/`.
5. **Zone 5 (`5_gold_marts`)**: `dim_product`, `dim_organization`, `dim_time`, `fact_transactions`, `gold_daily_revenue`, and `gold_monthly_product_summary`.
6. **Zone 6 (`6_reconciliation_audit`)**: Automated conservation checks (`audit_eod_reconciliation`, `audit_eod_latest`, `gold_reconciliation_summary`, `ods_to_gold_parity_check`) wired to a Dagster circuit breaker sensor.

</details>

---

## Key Design Choices & Trade-Offs

This project intentionally avoids heavier cluster runtimes where simpler SQL or database primitives perform faster and fit within tight memory limits. Full rationale and operational scenarios are documented in [Context & Architectural Decision-Making](docs/CONTEXT_AND_DECISION_MAKING.md).

| Area | Decision Made | Why It Matters |
| :--- | :--- | :--- |
| **Analytics Engine** | ClickHouse + single-thread dbt (`threads: 1`) | Runs complex analytical joins on one 4 GB VM without JVM overhead or concurrent OOM spikes. |
| **Storage Layer** | Zero-JVM versioned ZSTD Parquet snapshots (`PyIceberg`) | Keeps open Parquet snapshots and time-travel recovery without maintaining Spark, Hive, or Trino clusters. |
| **Temporal Joins** | Closed-open `[effective_from, effective_to)` temporal joins + `1970-01-01` anchor | Resolves exact intraday SKU and contract versions cleanly at timestamp boundaries without losing early rows. |
| **Ledger Security** | PostgreSQL deferred double-entry triggers + `Ed25519` | Guarantees balanced debits/credits at commit time and detects post-commit tampering. |
| **Bad Data Handling** | Split-horizon Quarantine DLQ (Gate 1 & Gate 2) | Protects healthy settlements when third-party carrier or reseller files contain corrupt records. |

---

## Verified Benchmarks & Live 3-Day Cloud Results

All cloud figures below were harvested directly from the completed 3-day real-clock showcase on a single GCP `e2-medium` VM (`2026-11-22` to `2026-11-24`), alongside local stress and verification gates (see [Phase 3 Benchmark](docs/benchmarks/phase3.md) and [Phase 4 Verification](docs/benchmarks/phase4.md)):

### Live 3-Day GCP `e2-medium` Showcase (`2026-11-22` to `2026-11-24`)

| Metric | Observed Live Cloud Result | Details / Scope | Reference |
| :--- | :--- | :--- | :--- |
| **3-Day Cleared Volume** | **`2,491,164` Gold tx / `9,964,692` postings** | `1,001,952` Day 1 + `503,616` Day 2 + `985,596` Day 3 (`184.49B IDR` rev, `173.29B IDR` HPP, `11.20B IDR` margin) | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **5-Leg Financial Conservation** | **`3 / 3` days `RECONCILED` (`0.00 IDR` variance)** | `0.00 IDR` & `0` tx delta across all 5 legs; `0` open breaks; `0` residual Hot ODS rows after `22-25s` daily evictions | [Settlement Engine](docs/SETTLEMENT_ENGINE.md) |
| **Live Day 2 SCD2 Cutover** | **`12:00:30 WIB` cutover (`0` boundary leakage)** | `TP-DATA-10GB` cleanly split `43,295` pre-cutover `V1/V1` (`<= 11:59:55`) vs. `41,824` `V2/V2` + `29,923` `V2/V1` (`>= 12:00:30`) | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **Day 3 Chaos & Parity Catch** | **`-1,500 IDR` fault + `2` dirty rows + `174`-row ODS catch** | Caught intentional carrier fault, `2` Gate-1 rows, and a 1-in-5,664 (`13.20M IDR`) ClickHouse dual-write gap; restated (`61.2s`) & `RECONCILED` | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **Cryptographic Audit Chain** | **`2,491,182` sealed events (`0` broken links)** | Contiguous `seq_no 1..2,491,476` SHA-256 chain sealed by `1` Ed25519 key (`public.security_audit_events`) | `scripts/verify_audit_chain.py` |
| **Memory, Compression & Cost** | **`760.6 MiB` peak query RAM / `6.18x` compression** | `2.44 GiB` CH disk vs `15.08 GiB` raw (`524.19 MiB` GCS ZSTD archive); `0` OOM kills in `3,830 MiB` cap; `~$3.22` 96h compute (`$0.00/hr` idle) | [Phase 3 Report](docs/benchmarks/phase3.md) |

### Local Stress & Quality Baselines

| Metric | Observed Result | Threshold / Baseline | Reference |
| :--- | :--- | :--- | :--- |
| **Fault Detection Recall** | `100.0%` (`27 / 27` scenarios, `0.0%` false positives) | Exact expected match | [Dirt Matrix](docs/dirt_matrix.md) |
| **dbt Build Time (350k rows)** | `58.40s` incremental (`lookback=3`) | `~412.30s` full rebuild (`7.1x` faster) | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **dbt Quickstart Build (1 day)** | `14.20s` | `<= 120.0s` budget | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **Peak ClickHouse Memory (350k)** | `540 MB` incremental / `1,120 MB` full rebuild | `1,665 MB` server cap | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **Peak Host Memory (`e2-medium`)** | `2,340 MB` (local stress) | `3,830 MB` system limit | [Phase 3 Report](docs/benchmarks/phase3.md) |
| **dbt Coverage (`dbt_telcopay`)** | `22` models, `1` seed, `77` data tests, `2` declarative unit tests | `91 / 91` Phase 4 build pass | [Phase 4 Report](docs/benchmarks/phase4.md) |

---

## Technical Deep-Dive Series

Full architectural breakdowns written in a pattern-driven style covering system trade-offs, data quality, ClickHouse NRT internals, temporal modeling, and production scaling are published in a 5-part companion series:

<!-- Replace # with your published article URLs once live -->
- **Prologue: TelcoPay Lakehouse (Interactive Schematic & The Two-Clock Problem)** - [Coming Soon](#)
- **Part 01: System Design Under Constraint (Dual-Clock Architecture on 4 GB RAM)** - [Coming Soon](#)
- **Part 02: Multi-Source Ingestion, 3-Tier WAP & Self-Healing DLQ** - [Coming Soon](#)
- **Part 03: ClickHouse NRT Speed Layer & `ReplacingMergeTree` Discipline** - [Coming Soon](#)
- **Part 04: Temporal Modeling (SCD2), Incremental dbt & Dagster Circuit Breakers** - [Coming Soon](#)
- **Part 05: Zero Dev/Prod Drift, Live CI/CD & Scaling to Terabytes** - [Coming Soon](#)

---

## Quickstart

Launch the interactive control menu or run any scenario headlessly using [run.py](run.py):

```bash
# Interactive menu with walkthroughs
python run.py

# End-to-end 1-command local quickstart
python run.py --quickstart
```

Common simulation and inspection commands:

```bash
python run.py --stress --days 7 --rows-per-day 5000   # 7-day multi-source load run
python run.py --chaos MISSING_IN_BILLER              # Inject anomaly to test EOD circuit breaker
python run.py --heal                                 # Inspect & replay quarantined records
python run.py --status                               # Check running services & health
python run.py --ui                                   # Open Dagster UI (http://localhost:3000)
python run.py --down                                 # Stop local Docker containers cleanly
```

<details>
<summary>Manual Seeding, dbt, and Verification Commands</summary>

```bash
# Seed all 5 sources + double-entry ledger directly
python scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE

# Run dbt transformations and schema/unit tests (always single-threaded on ClickHouse)
dbt seed --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
dbt run  --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
dbt test --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1

# Integrity, encoding, and test suite checks
python scripts/verify_anonymization.py
python scripts/verify_audit_chain.py
pytest tests/ -v
```

Core local endpoints once started: Dagster UI (`http://localhost:3000`), FastAPI Master Data (`:8001`), and PostgreSQL Core OLTP & Ledger (`:5434`).

</details>

---

### Known Limitations & Trade-Offs

- **Single-Threaded ClickHouse dbt (`threads: 1`)**: ClickHouse already parallelizes each individual SQL query across CPU cores. Running concurrent dbt threads on a 4 GB `e2-medium` host creates simultaneous hash-table allocations during closed-open `[effective_from, effective_to)` SCD2 temporal joins and aggregation steps, risking OOM kills. Enforcing `threads: 1` alongside `deploy/clickhouse_config/memory_guard.xml` trades concurrent model execution for stable single-node reliability.
- **`25 GB pd-standard` Disk IOPS Ceiling (`e2-medium`)**: Under the cost-capped `pd-standard` volume, running heavy backfill/EOD ELT during daytime streaming throttled intraday throughput from `~1M/day` to `~503.6k/day` (Day 2), whereas running EOD batches overnight sustained `~1M tx/day` cleanly (Day 1 & Day 3).
- **T+1 Reseller Settlement Window**: Secondary reseller batches (`VoucherHub`) finalize in next-day CSV drops rather than real-time webhooks, so live Hot ODS metrics track direct Core API traffic while full multi-source EOD conservation seals at end-of-day cutover.
- **Simulated External Systems**: Bank portals (`BNV`, `FCSB`), carrier billing (`CoreTelco`), and secondary reseller drops (`VoucherHub`) are faithfully generated by deterministic Python simulators inside `generator/` rather than live banking SFTP credentials.

---

## Documentation Guide

- **New to telecom clearing or curious why each tool was picked?** Read [Context & Architectural Decision-Making](docs/CONTEXT_AND_DECISION_MAKING.md).
- **Want the 6-zone diagram, layer schemas, and Hot ODS lifecycle?** Read [Architecture Deep Dive](docs/ARCHITECTURE.md).
- **Need the VAT (`PPN`), margin, waterfall, and 5-leg EOD formulas?** Read [Settlement Engine & Reconciliation](docs/SETTLEMENT_ENGINE.md).
- **Looking for full specs across all 18 engineering RFCs?** Browse [Grand Architecture RFC Index](docs/grand_architecture/README.md) or [Docs Overview](docs/README.md).
- **Working with an AI coding agent?** See [AGENTS.md](AGENTS.md) for non-negotiable repository guardrails.

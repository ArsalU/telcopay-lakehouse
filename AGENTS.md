# AGENTS.md - Autonomous AI Agent Operating Guidelines

> **Target Audience**: AI Coding Assistants (Claude Code, Cursor, GitHub Copilot, Gemini/Antigravity, Aider, Devin).  
> **Repository**: `telcopay-lakehouse` (TelcoPay Lakehouse - 5-Source Financial & Telecom Clearing Lakehouse)  
> **Status**: Active Open-Source Reference Architecture

---

## 1. Ground Truth & Architectural North Star

You are operating on **TelcoPay Lakehouse (`telcopay-lakehouse`)**: an open-source, production-grade 5-Source Financial & Telecom Clearing Lakehouse combining a PostgreSQL Double-Entry Accounting Ledger & Ed25519 Cryptographic Audit DMZ with ClickHouse Medallion OLAP (`dbt_telcopay`) and 6-Zone Dagster orchestration (`telcopay_orchestration`).

### Core Stack & 6-Zone Data Flow
```
[Zone 1: 5-Source Multi-Modal Ingestion (1_ingestion)]
  ├── Source 1: TelcoPay Core OLTP & Double-Entry Ledger (PostgreSQL :5434 + Ed25519 Audit DMZ)
  │             + ods_live_transactions (Near Real-Time Hot ODS Speed Layer : 7-Day TTL)
  ├── Source 2: Enterprise Master Data & SCD2 Service (FastAPI :8001 + MinIO Parquet Lookups)
  ├── Source 3: CoreTelco Carrier SFTP Settlement CSVs (Semicolon-delimited)
  ├── Source 4: Dual Corporate Bank Statements (BNV Indonesian CSV & FCSB English MCM CSV)
  └── Source 5: VoucherHub Secondary Reseller Server CSVs
         │
         ▼
[Zone 2: ClickHouse Bronze Staging (2_bronze_staging)]
  └── stg_transactions, stg_voucherhub_transactions, stg_master_data,
      stg_biller_settlement, stg_bank_mutations, stg_ledger_postings, stg_lookups
      (Apache Iceberg Bronze on S3/GCS with atomic staging-table reload into ClickHouse MergeTree : 31-Day Snapshot Retention)
         │
         ├──► [Zone 4: Split-Horizon Quarantine (4_quarantine_dlq)]
         │      └── input_failures (Gate 1), transformation_failures (Gate 2), observability_gate
         │          (Iceberg Time-Travel Self-Healing DLQ)
         ▼
[Zone 3: Silver Point-in-Time Cleansing (3_silver_cleansing)]
  └── int_transactions_enriched (ASOF LEFT JOIN + 1970-01-01 Epoch Bootstrap + 6-Level Waterfall)
         │
         ▼
[Zone 5: Gold Star Schema & Marts (5_gold_marts)]
  └── dim_product, dim_organization, dim_time, fact_transactions,
      gold_daily_revenue, gold_monthly_product_summary
         │
         ▼
[Zone 6: 6-Leg EOD Financial Conservation (6_reconciliation_audit)]
  └── audit_eod_reconciliation, audit_eod_latest, gold_reconciliation_summary,
      ods_to_gold_parity_check, reconciliation_circuit_breaker_sensor
```

---

## 2. Non-Negotiable Guardrails (The "NEVER DO" List)

### Guardrail 1 (G-01): NEVER Set `threads > 1` on ClickHouse
- **Rule**: `dbt_telcopay/profiles.yml` and all Dagster/CLI `dbt` invocations MUST stay at `threads: 1`, and `deploy/clickhouse_config/memory_guard.xml` must remain enforced. Multi-threaded dbt builds on ClickHouse cause concurrent memory spikes that trigger OOM failures on constrained hosts.

### Guardrail 2 (G-02): NEVER Mutate Dagster Database with Raw SQL
- **Rule**: Never execute raw `UPDATE`/`DELETE` statements against the Dagster PostgreSQL metadata database. Always use Dagster's Python API (`DagsterInstance.report_run_canceled()`) or GraphQL CLI (`python scripts/dagster_runner.py terminate-all`).

### Guardrail 3 (G-03): NEVER Use `anyLast()` for Deduplication or Conformed Dimensions
- **Rule**: Always use deterministic `argMax(column_name, s._loaded_at)` or `ReplacingMergeTree(_loaded_at)` + `FINAL` to guarantee deterministic records across parallel ClickHouse blocks.

### Guardrail 4 (G-04): Preserve Double-Entry Ledger Posting Contracts & UTF-8 Encoding Hygiene
- **Rule**:
  - Preserve public function signatures in `ledger/common/posting.py` (`post_entry`, `reverse_entry`, `get_account_balance`, `verify_zero_sum`).
  - Run `python scripts/verify_anonymization.py` before committing to ensure strict UTF-8 encoding and zero Windows-1252 Mojibake.
  - Never expose plaintext passwords in committed SQL or XML configs.

---

## 3. Directory Layout & Key Entry Points

| Directory / File | Role & Contents |
| :--- | :--- |
| [`ledger/`](ledger/) | Double-Entry Accounting Core, Ed25519 Cryptographic Audit DMZ, and SQL migrations `001` to `007` (including O(1) `public.partner_balances`). |
| [`generator/simulators/`](generator/simulators/) | Source 2 FastAPI Master Service (`:8001`), `CoreTelco` SFTP simulator, `BNV`/`FCSB` bank simulator, `VoucherHub` simulator. |
| [`dlt_ingest/`](dlt_ingest/) | Zero-JVM Apache Iceberg Storage Engine (`iceberg_catalog.py`), Time-Travel DLQ, and MinIO S3 staging sync. |
| [`scripts/seed_multi_source.py`](scripts/seed_multi_source.py) | Unified 5-source & ledger seeder supporting `--anomaly-mode NONE \| MISSING_IN_BILLER \| PRICE_MISMATCH \| UNRECORDED_TOPUP`. |
| [`scripts/bootstrap_hot_ods.py`](scripts/bootstrap_hot_ods.py) | Speed Layer Hot ODS table, MV & dictionary bootstrap (`ods.*`). |
| [`scripts/stream_ods_worker.py`](scripts/stream_ods_worker.py) | Standalone NRT Hot ODS continuous micro-batch streaming worker (`10s` timeout, bounded blip replay, mid-day outage alerts, periodic balance sync). |
| [`scripts/verify_e2_medium_readiness.py`](scripts/verify_e2_medium_readiness.py) | Automated 3-gate GCP `e2-medium` (4 GB RAM) cgroup & concurrency stress benchmark. |
| [`scripts/verify_audit_chain.py`](scripts/verify_audit_chain.py) | Cryptographic verifier for `audit_dmz.sealed_journal_chain` (JCS + SHA-256 + Ed25519). |
| [`scripts/verify_anonymization.py`](scripts/verify_anonymization.py) | Gate 0 scanner for UTF-8 encoding and Windows-1252 Mojibake. |
| [`dbt_telcopay/`](dbt_telcopay/) | ClickHouse dbt project (20 models, 1 seed, 67 schema tests). |
| [`telcopay_orchestration/`](telcopay_orchestration/) | 6-Zone Dagster orchestration package, circuit breaker sensor, and quarantine replay job. |
| [`docs/grand_architecture/`](docs/grand_architecture/) | 18 Grand Architecture RFC documents (`01` through `18`). |

---

## 4. Validated Command Cheat-Sheet

```bash
# Full Quickstart
make quickstart

# Seed 5 sources + Double-Entry Ledger
python scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE

# Run dbt locally (always threads=1)
dbt seed --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
dbt run  --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
dbt test --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1

# Verify UTF-8 Encoding & Cryptographic Audit Chain
python scripts/verify_anonymization.py
python scripts/verify_audit_chain.py

# Execute full pytest suite (83 passing tests)
pytest tests/ -v
```

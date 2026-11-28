# Data Quality Tiers Specification (TelcoPay Lakehouse)

> **Document Type**: Architecture & Operational Data Quality Standard  
> **Status**: Production Reference Standard  
> **Scope**: Tier 1 Boundary Contracts, Tier 2 Row Quarantine, Tier 3 WAP Gatekeeper

---

## 1. Executive Summary & Philosophy

> **In Plain English (3 Layers of Defense)**
> - **Tier 1 (Border Check)**: Reject corrupt, truncated, or wrong-delimiter files before a single byte touches staging.
> - **Tier 2 (Row Triage)**: Pull bad or unmapped rows out into quarantine so valid customer sales still settle on time.
> - **Tier 3 (Batch Sanity Check)**: Hold suspiciously empty or wildly inflated partitions in staging before swapping them live.

TelcoPay Lakehouse enforces this **Three-Tier Data Quality (DQ) Architecture** across every feed:

```
[Inbound Multi-Modal Feeds (CSV, SFTP, CDC, Parquet)]
                   │
                   ▼
  ┌──────────────────────────────────────────────────┐
  │ Tier 1: Boundary Data Contracts                  │ ──► [REJECT_FILE (Manifest)]
  │ (File-level, encoding, delimiter, trailer count) │     Zero staging writes
  └──────────────────────────────────────────────────┘
                   │ Pass
                   ▼
  ┌──────────────────────────────────────────────────┐
  │ Tier 2: Row-Level Quarantine & Cleansing         │ ──► [quarantine.input_failures]
  │ (Field schemas, Gate 1 structural, Gate 2 refer.) │     [quarantine.transformation_failures]
  └──────────────────────────────────────────────────┘
                   │ Valid Rows
                   ▼
  ┌──────────────────────────────────────────────────┐
  │ Tier 3: WAP Aggregate Gatekeeper                 │ ──► [raw.<t>__held (HELD in Manifest)]
  │ (Trailing 7-day median ± k·MAD, sum drift, nulls)│     Live tables 100% byte-identical
  └──────────────────────────────────────────────────┘
                   │ Pass
                   ▼
  [Live Production Lakehouse (raw.* -> silver.* -> gold.*)]
```

---

## 2. Detailed Tier Definitions

### Tier 1: Boundary Data Contracts (Transport & File Level)

| Attribute | Specification |
| :--- | :--- |
| **Layer** | Ingestion Edge (`dlt_ingest/contracts.py`, `dlt_ingest/manifest.py`) |
| **Execution Point** | Before any write to Apache Iceberg or ClickHouse `raw.*__staging` |
| **Triggers** | Undecodable bytes, forbidden UTF-8 BOM, delimiter mismatch, missing required columns, strict column order violations, declared `# TRAILER\|ROW_COUNT=N` mismatch, truncated transfer. |
| **Action** | **REJECT_FILE**: Drop is rejected immediately. Status recorded as `REJECTED` in `ops.ingestion_manifest` with diagnostic reason code. Zero bytes written to raw or staging tables. |
| **Recovery** | Upstream partner redelivers corrected drop or resends truncated transfer. |

### Tier 2: Row-Level Quarantine (Structural & Referential Integrity)

| Attribute | Specification |
| :--- | :--- |
| **Layer** | Bronze Staging & Silver Transformation (`dlt_ingest/contracts.py`, Gate 1 macro, Gate 2 SCD2) |
| **Execution Point** | During in-flight parsing and dbt silver enrichment |
| **Triggers** | Invalid data types, locale mismatches (e.g., English numbers in Indonesian BNV CSV), non-positive amounts, out-of-range monetary bounds, unmapped product codes, unregistered partner IDs. |
| **Action** | **QUARANTINE**: Offending records are routed to Iceberg DLQs (`quarantine.input_failures` and `quarantine.transformation_failures`) with deterministic reason codes (`CONTRACT_<FIELD>_<RULE>`, `UNMAPPED_PRODUCT`, `UNMAPPED_PARTNER`). Valid rows in the same drop proceed cleanly! |
| **Recovery** | Corrective patches queued in `quarantine.dlq_replay_queue` and promoted via `quarantine_replay_job`. |

### Tier 3: Aggregate Write-Audit-Publish (Pre-Publish Partition Gate)

| Attribute | Specification |
| :--- | :--- |
| **Layer** | ClickHouse Atomic Swap Boundary (`dlt_ingest/wap_audit.py`, `dlt_ingest/iceberg_catalog.py`) |
| **Execution Point** | On `raw.<t>__staging` *before* executing `ALTER TABLE raw.<t> REPLACE PARTITION` |
| **Triggers** | Empty partition, negative total monetary volume, partition row count outside trailing 7-day `median ± max(4·MAD, 10%·median)`, or monetary sum drifting by > 25% from history. |
| **Action** | **HELD**: The atomic swap is aborted. Staged rows are copied to `raw.<t>__held`, `__staging` is truncated, and the live published table remains **100% byte-identical**. Manifest row updated to `HELD`. |
| **Recovery** | Reviewed by Data Operations. If legitimate (e.g., marketing campaign or planned volume jump), released into live tables via Dagster `release_held_load_job` (`telcopay_orchestration/ops/wap_release.py`). |

---

## 3. Threshold Constants Governance

All Tier 3 statistical bounds are defined as immutable named constants in `dlt_ingest/wap_audit.py`:

```python
TIER3_WINDOW_DAYS = 7          # Historical baseline window (trailing days)
TIER3_MIN_HISTORY_DAYS = 5     # Minimum days required before activating outlier MAD band
TIER3_MAD_K = 4.0              # Multiplier for Median Absolute Deviation
TIER3_MIN_REL_BAND = 0.10      # Relative tolerance floor (prevents false positives on static seeds)
TIER3_MAX_SUM_DRIFT_PCT = 0.25 # Allowable aggregate monetary sum drift (25%)
```

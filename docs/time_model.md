# TelcoPay Lakehouse Time Model & Temporal Semantics

> **Status**: Active Reference Document  
> **Applicability**: TelcoPay Lakehouse (Bronze Staging, Silver Point-in-Time Cleansing, Gold Star Schema)  
> **RFC Reference**: Grand Architecture RFC 02 & RFC 07  

## At a Glance: Why 5 Timestamps Matter
- **Event Time (`transaction_timestamp`) decides the bill and partition**: Which calendar day owns the sale, and which price contract was active at purchase time.
- **Valid Time (`effective_from`, `effective_to`) freezes historical margins**: Prevents mid-month price edits from rewriting yesterday's profit.
- **Source Version + Physical Load Time keep deduplication deterministic**: Ties break reliably across out-of-order CSVs and parallel ClickHouse block writes without guessing.

---

## 1. Overview & Architectural Principles

Financial and telecom clearing pipelines operate under strict temporal disciplines. Mixing event, valid, ingestion, or technical system load timestamps causes silent mispricing, improper financial statement attribution, and non-deterministic deduplication.

TelcoPay Lakehouse explicitly separates temporal coordinates into five distinct semantics across all 5 data sources and all 6 lakehouse zones:

| Time Coordinate | Column Name(s) | Type | Domain / Scope | Semantic Definition |
| :--- | :--- | :--- | :--- | :--- |
| **Event Time** | `transaction_timestamp`, `settlement_date` | `DateTime64(3, 'UTC')`, `Date` | Business Domain | The physical wall-clock instant when the transaction occurred at the partner terminal or carrier switch. |
| **Valid Time** | `effective_from`, `effective_to` | `DateTime64(3, 'UTC')` | Business / Regulatory | The temporal interval during which a master data record (product catalog, partner contract) was legally and operationally active. |
| **Ingestion Time** | `_ingested_at` | `DateTime64(3, 'UTC')` | Lakehouse Boundary | The UTC timestamp when the raw boundary contract parser ingested the physical batch or file drop. |
| **Source Version** | `_source_version` (`record_revision`) | `UInt64` | Source System | Monotonically increasing revision number emitted by the source system or file restatement sequence. |
| **Physical Load Time** | `_loaded_at` | `DateTime64(3, 'UTC')` | ClickHouse OLAP | ClickHouse `now64(3, 'UTC')` insertion timestamp. Technical audit metadata **only**; strictly prohibited as a business version. |

---

## 2. Temporal Coordinate Specifications

### 2.1 Event Time (`transaction_timestamp`, `settlement_date`)
- **Source of Truth**: Partner device / POS, CoreTelco SFTP CDRs, bank clearing engines.
- **Partitioning & Pruning**:
  - `gold.fact_transactions` partitions on `toYYYYMM(date_key)` where `date_key = toDate(transaction_timestamp)`.
  - Incremental dbt models filter on `incremental_date_filter('transaction_date')`.
- **Constraint**: Event time is immutable once committed. Late-arriving events are assigned to their historical event date partition, triggering partition-level incremental reprocessing.

### 2.2 Valid Time (`effective_from`, `effective_to`)
- **Scope**: Source 2 Master Data (`stg_master_data`, `dim_product`, `dim_organization`).
- **Interval Semantics**: Half-open interval `[effective_from, effective_to)`.
  - Record is active if and only if `effective_from <= event_time < effective_to`.
- **Epoch Bootstrap Guard**:
  - Version 1 records (`version_num = 1`) are bootstrapped to `1970-01-01 00:00:00 UTC` to eliminate temporal edge cases where transactions occur within seconds of system startup before master data initial sync.
  - Open-ended active records have `effective_to = 2099-12-31 23:59:59 UTC`.

### 2.3 Ingestion Time (`_ingested_at`)
- **Scope**: Propagated across Bronze, Staging, Silver, and Quarantine.
- **Role**: Captures the exact boundary ingestion moment when the file or micro-batch crossed into the lakehouse via `dlt_ingest.contracts` and `dlt_ingest.manifest`.
- **SLA & Freshness Monitoring**:
  - Ingestion lag = `_ingested_at - transaction_timestamp`.
  - Hot ODS vs Bronze replication lag tracking.

### 2.4 Source Version (`_source_version` / `record_revision`)
- **Scope**: Staged records across all sources.
- **Semantic Role**: Represents monotonic versioning assigned by source databases or restatement batches.
  - In `stg_transactions` and `stg_voucherhub_transactions`, deduplication uses:
    ```sql
    argMax(column, tuple(s.record_revision, s._loaded_at))
    ```
  - Ties break deterministically: if `record_revision` is equal, the latest load wins; higher revisions strictly supersede lower revisions regardless of out-of-order delivery.

### 2.5 Physical Load Time (`_loaded_at`)
- **Scope**: ClickHouse storage engine metadata.
- **Strict Anti-Pattern (G-03)**:
  - `_loaded_at` reflects physical block write time in ClickHouse.
  - **NEVER** use `_loaded_at` alone to infer business transaction ordering or master data validity.
  - ReplacingMergeTree engines specify `ReplacingMergeTree(_loaded_at)` for compaction cleanup, but all SQL projections must use deterministic `argMax(..., tuple(record_revision, _loaded_at))` or `argMax(..., _loaded_at)`.

---

## 3. Row-Level Lineage Propagation

Every record in the Medallion architecture retains end-to-end traceability to its physical raw drop:

```
[Raw CSV / JSON Drop on Disk]
       │
       ▼
[Zone 1 & 2: ClickHouse Raw & Staging]
  ├── _source_file       (e.g., 'voucherhub_2026-06-01.csv' or 'biller_settlement_2026-06-01.csv')
  ├── _source_row        (1-based physical line index in source file)
  ├── _file_sha256       (SHA-256 hash of the ingested source payload)
  ├── _ingested_at       (UTC timestamp of file contract admission)
  └── _source_version    (Source revision integer)
       │
       ▼
[Zone 3: Silver int_transactions_enriched]
  └── Preserves all 5 lineage columns
       │
       ▼
[Zone 5: Gold fact_transactions]
  └── Carries _source_file, _source_row
```

This lineage contract guarantees that any ledger variance, DLQ quarantine event, or auditor inquiry on a Gold row can be mapped back to the byte-for-byte source file and exact line number within milliseconds.

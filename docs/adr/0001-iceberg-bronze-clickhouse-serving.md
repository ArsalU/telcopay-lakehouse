# ADR 0001: Apache Iceberg Bronze on Object Storage with ClickHouse MergeTree Serving Layer

## Status
Accepted

## Date
2026-11-04

## Context
In `telcopay-lakehouse`, our architectural goal is to ingest 5 multi-modal operational and external clearing sources (PostgreSQL OLTP double-entry ledger, FastAPI SCD2 enterprise master data, CoreTelco SFTP carrier settlement drops, dual corporate bank CSV statements, and VoucherHub reseller CSV drops), preserve an immutable, open-standard data lake archive, and provide sub-second OLAP queries across millions of transactions with strict financial conservation and DLQ self-healing.

Initially, early marketing claimed "zero-copy ClickHouse integration", suggesting that ClickHouse queried Iceberg snapshot files on MinIO/GCS directly with zero local storage footprint and zero performance penalty. In practice on resource-constrained compute (e.g. GCP `e2-medium` with 4 GB RAM):
1. **Remote Parquet latency & memory spikes**: Querying `icebergS3(...)` or `s3(...)` directly on every dbt transformation run or BI aggregate query causes concurrent remote S3 fetch buffers, unpredictable network jitter, and higher memory consumption during large joins and window functions.
2. **ClickHouse Mutation Limitations on Object Storage**: Direct S3/Iceberg tables in ClickHouse do not natively support atomic `ALTER TABLE ... REPLACE PARTITION` or `ALTER TABLE ... DELETE WHERE ... SETTINGS mutations_sync = 1` required for idempotent DLQ self-healing and deterministic replay.
3. **Open Standards vs OLAP Speed**: True lakehouse compliance requires table formats that can be queried by external open-source engines (e.g. DuckDB, Trino, Spark, PyIceberg) without vendor lock-in to ClickHouse.

## Decision
We decouple **System of Record (Bronze Storage)** from **Serving Layer (OLAP Compute)**:
1. **Bronze System of Record (`bronze.*`)**:
   - Stored as Apache Iceberg tables on S3/MinIO/GCS using zero-JVM PostgreSQL `SqlCatalog` and PyIceberg.
   - Every ingestion batch commits an immutable Iceberg snapshot with ACID guarantees, parent-child snapshot lineage, and Parquet data files compressed with ZSTD (level 1).
   - Serves as the authoritative source of truth for time-travel audits, disaster recovery, DLQ forensics, and cross-engine interoperability (e.g. DuckDB, Spark).
2. **Serving & Cleansing Layer (`raw.*` -> `silver` -> `gold`)**:
   - Committed Iceberg snapshots are synchronized into local ClickHouse `raw.*` tables using an atomic staging table reload pattern (`raw.<t>__staging` populated from `icebergS3(...)` followed by `ALTER TABLE raw.<t> REPLACE PARTITION ...` for date-partitioned event tables, or `EXCHANGE TABLES` for unpartitioned SCD2 dimensions).
   - This provides pure zero-empty-window atomicity: queries reading `raw.<t>` during reload never observe truncated or partial tables.
   - Subsequent Silver and Gold dbt models execute against high-performance local ClickHouse `MergeTree` and `ReplacingMergeTree` storage with skip-index bloom filters and deterministic `argMax` deduplication.

## Trade-offs & Consequences
### Advantages:
- **Zero Empty Window**: Ingestion reloads happen atomically in ClickHouse without exposing temporary drops or empty tables to concurrent BI queries.
- **Engine Performance**: Local `MergeTree` storage allows sub-second query performance and low-memory operations on `e2-medium` (4 GB RAM).
- **Vendor-Neutral Auditability**: Any Iceberg-compatible tool (DuckDB, PyIceberg, AWS Athena, BigQuery BigLake) can read the raw bronze data directly from S3.
- **Time-Travel DLQ**: Reprocessing or forensic audit can read specific historical Iceberg snapshots via `snapshot_id` or timestamp.

### Costs & Mitigations:
- **Storage Duplication**: Data exists both as Parquet in S3/MinIO and as ClickHouse columns in `raw.*`. At small-to-medium scale (e.g. 50k rows/day), this overhead is negligible (~tens of megabytes).
- **Snapshot File Accumulation**: Frequent micro-batch commits can produce small file fragmentation. We enforce automated snapshot expiration (`expire_old_iceberg_snapshots(retention_days=31)`) and periodic compaction (`compact_table(target_file_size_bytes=134_217_728)`).

## What to Drop at Enterprise Scale
At large-scale enterprise deployments (e.g. >100M events/day or managed ClickHouse Cloud):
1. **Shared Metadata / Shared-MergeTree**: Transition ClickHouse to native Iceberg catalog engines (e.g. ClickHouse S3 Queue engine or Iceberg table engine with local caching) once ClickHouse maturely supports native caching and metadata awareness without full table reloads.
2. **External Compactor**: Replace Python-based PyIceberg compaction with an external Spark/Flink Iceberg maintenance service or AWS Glue Iceberg compaction job.

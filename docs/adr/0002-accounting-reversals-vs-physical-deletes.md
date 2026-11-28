# ADR 0002: Upstream Retractions, Soft Deletes, and Immutable Accounting Reversals in Financial Clearing Lakehouse

## Status
Accepted

## Date
2026-11-10

## Context
In `telcopay-lakehouse`, our lakehouse ingests high-velocity financial and telecom clearing events across five multi-modal sources:
1. TelcoPay Core OLTP & Double-Entry General Ledger (PostgreSQL 16 + Ed25519 Cryptographic Audit DMZ)
2. Enterprise Master Data & SCD2 Service (FastAPI + MinIO Parquet)
3. CoreTelco Carrier SFTP Semicolon CSV Settlements
4. Dual Corporate Bank Statements (BNV Indonesian CSV & FCSB English CSV)
5. VoucherHub Secondary Reseller Drops

In operational clearing, transactions are subject to cancellations, refund requests, partner drops, and upstream data retractions. A critical architectural challenge is how to handle record retractions and soft deletes in downstream OLAP tables without violating double-entry accounting integrity or corrupting cryptographic audit trails.

### The Conflict: Accounting Immutability vs OLAP Deletions
1. **Accounting Immutability Standard (GAAP / Bank Indonesia Clearing Regulations)**:
   - Posted general ledger journal entries (`ledger.journal_entries`, `ledger.journal_lines`) are legally immutable.
   - Physical SQL `DELETE` or `UPDATE` operations are forbidden. Any correction, cancellation, or retraction must occur strictly through compensating reversal journal entries (`event_type = 'REVERSAL'` or `'ADJUSTMENT'`).
   - Every entry is sealed in `audit_dmz.sealed_journal_chain` using RFC 8785 JSON Canonicalization Scheme (JCS), SHA-256 state hashing, and Ed25519 digital signatures. Physical deletion breaks the cryptographic hash chain.

2. **OLAP Serving Consistency**:
   - Business analysts querying `gold_daily_revenue` or `fact_transactions` expect that a cancelled transaction does not contribute to recognized revenue, wholesale COGS liability, or partner settlement fees.
   - Re-instated records (e.g., a disputed transaction subsequently validated upstream) must seamlessly re-appear in clearing totals.
   - In ClickHouse, performing raw `ALTER TABLE ... DELETE` mutations on high-velocity tables causes background mutation churn, merge locks, and memory spikes on resource-constrained compute (e.g. GCP `e2-medium` 4 GB RAM).

## Decision

We adopt a **Three-Tier Retraction & Deletion Architecture**:

### 1. General Ledger & Cryptographic DMZ: Strict Compensating Reversals
- Physical SQL `DELETE` is prohibited across all `ledger.*` and `audit_dmz.*` tables.
- Cancellations are posted via `reverse_entry(session, journal_id, reason)` which generates a new, compensating journal entry with reciprocal debits and credits, preserving the zero-sum ledger conservation invariant (`verify_zero_sum() == 0`).
- The compensating entry receives a new Ed25519 cryptographic block in `sealed_journal_chain`, guaranteeing an unbroken audit trail.

### 2. ClickHouse Bronze Serving Layer: Versioned Deduplication & Native `is_deleted`
- We verified that the pinned ClickHouse version (**24.8.14.39 LTS**) natively supports `ReplacingMergeTree([ver, [is_deleted]])`.
- In Bronze tables (`raw.transactions`, `raw.voucherhub_transactions`), records are tracked with monotonic revisions (`record_revision` / `_source_version`) and `_loaded_at`.
- When an upstream system retracts a record:
  - An updated event is emitted with incremented `record_revision` and `status = 'REVERSED'` / `status = 'CANCELLED'` (or `is_deleted = 1`).
  - Staging deduplication via `argMax(..., tuple(s.record_revision, s._loaded_at))` deterministically picks the highest revision as the active state.
  - For tables configured with `ReplacingMergeTree(ver, is_deleted)`, ClickHouse's background merge and `FINAL` queries automatically mask rows marked `is_deleted = 1`.

### 3. Silver & Gold Marts: Zero-Revenue Exclusion and Selective Re-instatement
- In `int_transactions_enriched.sql`:
  - Records with `status = 'REVERSED'` or `status = 'CANCELLED'` have their financial measures explicitly zeroed out:
    ```sql
    toDecimal64(if(status IN ('REVERSED', 'CANCELLED'), 0, amount), 2) AS gross_revenue_idr,
    toDecimal64(if(status IN ('REVERSED', 'CANCELLED'), 0, raw_wholesale_cost_hpp), 2) AS wholesale_cost_hpp,
    toDecimal64(if(status IN ('REVERSED', 'CANCELSED'), 0, amount - raw_wholesale_cost_hpp), 2) AS net_margin_idr
    ```
  - In `gold.fact_transactions`, the retracted record is retained for audit traceability (`status = 'REVERSED'`), but contributes zero IDR to revenue aggregations in `gold_daily_revenue`.
  - If a record is subsequently re-instated upstream with an incremented revision and `status = 'SUCCESS'`, the staging layer picks the new revision, and the record's revenue returns to `gold_daily_revenue` upon incremental reload.

## Trade-offs & Consequences

### Advantages:
1. **Audit Conservation**: Historical records are never permanently erased from the lakehouse archive. Regulators and auditors can inspect the complete lifecycle of a retracted transaction in Bronze Iceberg storage.
2. **Deterministic OLAP Serving**: Zero mutations (`ALTER TABLE DELETE`) are executed on ClickHouse serving tables, eliminating mutation queues and memory pressure on `e2-medium`.
3. **Re-instatement Support**: An accidental retraction can be corrected upstream simply by publishing a new revision with `status = 'SUCCESS'`.
4. **Zero Impact on Cryptographic Audit**: The Ed25519 DMZ chain remains 100% valid because reversals append new blocks rather than modifying historical blocks.

### Operational Rules:
- Downstream models querying `ReplacingMergeTree` tables MUST use deterministic `argMax(col, tuple(revision, _loaded_at))` or `FINAL` per Guardrail G-03.
- Ingestion pipelines must extract `origin = 'RECON_ADJUSTMENT'` to prevent reconciliation adjustments from triggering circular break variance.
- Automated tests in `tests/test_recon_adjustments_and_retractions.py` verify that retracted records disappear from revenue calculations and re-instated records return.

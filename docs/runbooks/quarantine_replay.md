# Runbook: Quarantine DLQ Triage & Automated Replay Procedure

> **Target Audience**: Data Engineers, Platform Operators, Financial Clearing Ops  
> **System**: TelcoPay Lakehouse Split-Horizon Quarantine & DLQ Replay Engine  
> **Classification**: Standard Operating Procedure (SOP-001)

---

## 1. Overview & Architecture

TelcoPay Lakehouse implements a 2-Gate split-horizon quarantine mechanism:
- **Gate 1 (Input Failures)**: Structural validation evaluated in-memory via PyArrow vectorized compute before landing (e.g., negative amounts, malformed transaction IDs, missing mandatory routing codes). Committed directly to Apache Iceberg table `quarantine.input_failures`.
- **Gate 2 (Transformation Failures)**: Business logic, SCD2 interval lookups, and pricing consistency checks evaluated during dbt silver modeling. Captured in `quarantine.transformation_failures`.
- **DLQ Replay Queue**: Central orchestration table `quarantine.dlq_replay_queue` tracking items scheduled for replay, execution attempts, error logs, and terminal states (`PENDING`, `READY_FOR_REPLAY`, `REPLAYED`, `FAILED`).

---

## 2. DLQ Triage Workflow

### Step 2.1: Inspect Active Quarantine Records
Query ClickHouse to assess failed records across Gate 1 and Gate 2:

```sql
-- Count failures by validation reason
SELECT failure_reason, count() AS record_count, min(created_at) AS earliest_tx, max(created_at) AS latest_tx
FROM quarantine.input_failures
GROUP BY failure_reason
ORDER BY record_count DESC;

-- Inspect pending replay queue items
SELECT replay_id, original_tx_id, source_table, status, retry_count, created_at
FROM quarantine.dlq_replay_queue
WHERE status IN ('PENDING', 'READY_FOR_REPLAY', 'FAILED')
ORDER BY created_at ASC;
```

### Step 2.2: Identify Root Cause
1. **Schema Mismatch / Malformed Ingestion**: Inspect `raw_payload` in `quarantine.input_failures` to identify broken producer formatting.
2. **Catalog / Price Drift**: Verify if a new SKU was introduced without corresponding catalog entries in `ods.catalog_products` or `raw.catalog_products`. If missing, insert the product into the master catalog first.

---

## 3. Replay Execution Procedure

### Step 3.1: Stage Records for Replay
Update the status of validated corrections in `quarantine.dlq_replay_queue`:

```sql
ALTER TABLE quarantine.dlq_replay_queue
UPDATE status = 'READY_FOR_REPLAY', retry_count = retry_count + 1, updated_at = now()
WHERE replay_id IN ('<REPLAY_ID_1>', '<REPLAY_ID_2>')
SETTINGS mutations_sync = 1;
```

### Step 3.2: Trigger the Dagster Replay Job
Execute the dedicated quarantine replay job:

**Via Dagster Web UI**:
1. Open Dagster UI at `http://127.0.0.1:3000` (or host proxy).
2. Navigate to **Jobs** > `quarantine_replay_job`.
3. Click **Launch Run**.

**Via CLI**:
```bash
python scripts/dagster_runner.py launch quarantine_replay_job
```

### Step 3.3: Verify Replay Completion & EOD Reconciliation
The replay job performs the following sequential operations:
1. Reads all rows with `status = 'READY_FOR_REPLAY'`.
2. Commits corrected rows to the designated Apache Iceberg bronze table.
3. Reloads the ClickHouse `raw.*` staging partition atomically.
4. Executes single-threaded dbt run: `dbt build --threads 1`.
5. Verifies 6-leg reconciliation status in `quarantine.audit_eod_latest`.
6. Only when `status == 'RECONCILED'` and `max_abs_variance_idr == 0.00`, transitions queue status to `REPLAYED`.

Verify status in ClickHouse:
```sql
SELECT settlement_date, reconciliation_status, max_abs_variance_idr, _audited_at
FROM quarantine.audit_eod_latest
WHERE settlement_date = '<AFFECTED_DATE>';
```

---

## 4. Troubleshooting & Escalation

- **Replay Fails with `CIRCUIT_BREAKER_TRIPPED`**: Check `docs/runbooks/circuit_breaker_triage.md`.
- **Duplicate Prevention**: The engine uses deterministic deduplication `argMax(..., tuple(_loaded_at, record_revision))` and `ReplacingMergeTree`, ensuring duplicate replay attempts do not inflate financial metrics.

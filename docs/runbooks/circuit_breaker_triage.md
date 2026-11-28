# Runbook: Financial Reconciliation Circuit Breaker Triage

> **Target Audience**: Financial Controllers, Lakehouse Operators, On-Call Data Engineers  
> **System**: TelcoPay Lakehouse 6-Leg Financial Conservation & Audit Circuit Breaker  
> **Classification**: Incident Management Procedure (SOP-002)

---

## 1. Overview & Circuit Breaker Mechanics

TelcoPay Lakehouse enforces end-of-day zero-variance financial conservation across 6 data legs:
1. **Leg 1**: PostgreSQL Core OLTP transactions.
2. **Leg 2**: CoreTelco Carrier SFTP settlement CSVs.
3. **Leg 3**: Corporate Bank statements (BNV IDR & FCSB MCM).
4. **Leg 4**: VoucherHub secondary reseller distributions.
5. **Leg 5**: Double-Entry Accounting Ledger (`ledger.journal_entries`).
6. **Leg 6**: Intraday Hot ODS Speed Layer (`ods.live_transactions`).

When any leg exhibits an absolute variance `abs_variance > 0.00 IDR` (or configurable tolerance limit):
- `quarantine.audit_eod_reconciliation` records `reconciliation_status = 'CRITICAL_VARIANCE'`.
- `quarantine.audit_eod_latest` reflects `CRITICAL_VARIANCE`.
- Dagster sensor `reconciliation_circuit_breaker_sensor` halts downstream gold mart refreshes (`gold_daily_revenue`, `gold_monthly_product_summary`) to prevent publishing tainted financial metrics to BI consumers.

---

## 2. Emergency Triage Procedure

### Step 2.1: Inspect the Circuit Breaker Alert
Upon receiving an alert (Slack / PagerDuty / Dagster Sensor failure):

```sql
SELECT
    settlement_date,
    reconciliation_status,
    leg1_oltp_amount_idr,
    leg2_biller_amount_idr,
    leg3_bank_amount_idr,
    leg4_voucherhub_amount_idr,
    leg5_ledger_amount_idr,
    max_abs_variance_idr,
    variance_leg1_vs_leg2,
    variance_leg1_vs_leg3,
    variance_leg1_vs_leg5,
    _audited_at
FROM quarantine.audit_eod_latest
WHERE reconciliation_status != 'RECONCILED'
ORDER BY settlement_date DESC;
```

### Step 2.2: Isolate the Diverging Leg

| Divergence Pattern | Root Cause Hypothesis | Investigation Action |
| :--- | :--- | :--- |
| `variance_leg1_vs_leg2 != 0` | Carrier settlement batch missing or delayed; pricing fee mismatch | Check SFTP ingest bucket `telcopay-data-lake-raw/source_3_carrier/` for unparsed CSVs. |
| `variance_leg1_vs_leg3 != 0` | Unreconciled bank transfer; bank fee deduction not logged | Inspect `stg_bank_mutations` for unmatched mutation reference codes. |
| `variance_leg1_vs_leg5 != 0` | Unposted double-entry journal entry or transaction without compensating debit | Verify PostgreSQL `ledger.journal_entries` and run `scripts/verify_audit_chain.py`. |
| `max_abs_variance_idr > 0` on historical date | Late-arriving straggler transactions modified settled business date | Inspect `telcopay_orchestration/ops/ods_promoter.py` straggler sweep logs. |

---

## 3. Remediation & Unfreezing Downstream Marts

### Step 3.1: Apply Compensating Entry or Reprocess Missing Batch
1. If transactions were missing in the ledger, post compensating journal entries via `ledger/common/posting.py:post_entry`.
2. If carrier SFTP files were corrupted, re-ingest the corrected batch to Apache Iceberg via `scripts/seed_multi_source.py` or ingest pipelines.

### Step 3.2: Re-run Reconciliation Pipeline
Execute the reconciliation rebuild in ClickHouse:

```bash
# Run single-threaded dbt models for the affected settlement window
dbt run --select stg_biller_settlement stg_ledger_postings audit_eod_reconciliation audit_eod_latest --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
```

### Step 3.3: Verify 0.00 IDR Variance & Circuit Breaker Reset
Confirm that `quarantine.audit_eod_latest` shows:
- `reconciliation_status == 'RECONCILED'`
- `max_abs_variance_idr == 0.00`

```sql
SELECT settlement_date, reconciliation_status, max_abs_variance_idr
FROM quarantine.audit_eod_latest
WHERE settlement_date = '<AFFECTED_DATE>';
```

Once `RECONCILED`, the Dagster `reconciliation_circuit_breaker_sensor` automatically unfreezes, allowing downstream gold marts to refresh normally.

# 5-Leg Financial Clearing Conservation & Break Management

> **Source**: `lakehouse.recon_summary` & `lakehouse.recon_breaks`  
> **Tolerance**: `RECON_TOLERANCE_IDR = 0.01 IDR`

---

## 5-Leg End-of-Day Reconciliation Summary

```sql eod_recon_summary
SELECT
    settlement_date,
    recon_status,
    leg1_ledger_revenue_idr,
    leg2_gold_revenue_idr,
    variance_ledger_vs_gold_rev_idr,
    variance_gold_vs_biller_hpp_idr,
    variance_ledger_vs_bank_cash_idr,
    variance_bank_vs_biller_topup_idr,
    variance_gold_vs_biller_tx_count
FROM lakehouse.recon_summary
ORDER BY settlement_date
```

<DataTable data={eod_recon_summary}/>

---

## Active & Historical Reconciliation Breaks

```sql recon_breaks_table
SELECT
    break_id,
    leg_id,
    settlement_date,
    left_value,
    right_value,
    variance_idr,
    direction_label,
    reason_code,
    age_days,
    aging_bucket,
    status
FROM lakehouse.recon_breaks
ORDER BY settlement_date DESC, leg_id
```

<DataTable data={recon_breaks_table}/>

---

## Break Aging & Status Lifecycle

```text
  [ OPEN ]  ──► (Operator Triage) ──►  [ EXPLAINED ]
                                            │
               ┌────────────────────────────┴───────────────────────────┐
               ▼                                                        ▼
        [ ADJUSTED ]                                             [ WRITTEN_OFF ]
```

- **Aging Buckets**: `0-1d`, `2-3d`, `4-7d`, `8+d` (`open_breaks_aging_8plus_check` triggers ERROR alert).
- **Loop Prevention**: Adjusting entries carry `origin = 'RECON_ADJUSTMENT'` and scoped `idempotency_key` predicates so resolving one leg never triggers secondary breaks on unrelated legs.

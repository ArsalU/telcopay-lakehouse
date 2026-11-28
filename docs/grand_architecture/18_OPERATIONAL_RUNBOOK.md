# RFC 18: Day-2 Operational Runbook (Triage for `CRITICAL_VARIANCE` & Quarantine Replay)

> **Status**: Ratified & Implemented  
> **Implementation**: `quarantine.audit_eod_latest`, `telcopay_orchestration/ops/quarantine_replay.py`, `scripts/dagster_runner.py`

---

## 1. Triaging a `CRITICAL_VARIANCE` Circuit Breaker Alert

When `reconciliation_circuit_breaker_sensor` halts downstream runs, inspect `quarantine.audit_eod_latest`:

```sql
SELECT
    settlement_date,
    recon_status,
    variance_ledger_vs_gold_rev_idr,
    variance_gold_vs_biller_hpp_idr,
    variance_ledger_vs_bank_cash_idr,
    variance_bank_vs_biller_topup_idr
FROM quarantine.audit_eod_latest
ORDER BY settlement_date;
```

- **`variance_ledger_vs_gold_rev_idr != 0`**: Check `quarantine.transformation_failures` (Gate 2 DLQ) for valid sales that were quarantined before reaching `gold.fact_transactions`. Heal and replay via `replay_transformation_failures()`.
- **`variance_gold_vs_biller_hpp_idr != 0`**: Inspect `stg_biller_settlement` vs. `gold.fact_transactions` for missing carrier SFTP records (`MISSING_IN_BILLER`) or mid-day carrier HPP surcharges (`PRICE_MISMATCH`) not yet updated in `public.master_products`.
- **`variance_ledger_vs_bank_cash_idr != 0`**: Inspect `stg_bank_mutations` (`BNV` / `FCSB`) for unrecorded partner deposit transfers (`UNRECORDED_TOPUP`) and post the corresponding `record_partner_topup` journal entry.
- **`variance_bank_vs_biller_topup_idr != 0`**: Verify upstream carrier wire confirmations in `raw.master_biller_topup_confirmations`.

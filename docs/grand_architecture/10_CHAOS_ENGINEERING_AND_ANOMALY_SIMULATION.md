# RFC 10: Chaos Engineering & Cross-System Anomaly Simulation

> **Status**: Ratified & Implemented  
> **Implementation**: `scripts/seed_multi_source.py`, `generator/simulators/`, `tests/test_five_leg_reconciliation.py`

---

## 1. Deterministic Anomaly Modes (`--anomaly-mode`)

`scripts/seed_multi_source.py` supports 4 deterministic cross-system financial anomaly modes to test the 5-Leg EOD Reconciliation Engine and Dagster circuit breaker:

| Anomaly Mode | Injected Fault | Affected Variance Vector | Expected `recon_status` |
| :--- | :--- | :--- | :--- |
| `NONE` | Zero anomalies; 100% conservation across all 5 sources | All 4 vectors = `0.00 IDR` | `'RECONCILED'` |
| `MISSING_IN_BILLER` | Drops 2 settled transactions from `CoreTelco` SFTP CSV on the final settlement day | `variance_gold_vs_biller_hpp_idr > 0` | `'CRITICAL_VARIANCE'` |
| `PRICE_MISMATCH` | Adds `+250.00 IDR` wholesale HPP surcharge to the first 5 rows in `CoreTelco` SFTP CSV | `variance_gold_vs_biller_hpp_idr < 0` | `'CRITICAL_VARIANCE'` |
| `UNRECORDED_TOPUP` | Injects an unrecorded `Rp 5,000,000` partner deposit credit into `BNV` bank statement CSV without a matching Ledger posting | `variance_ledger_vs_bank_cash_idr < 0` | `'CRITICAL_VARIANCE'` |

# RFC 15: Multi-Tenant Clearing & Dual-Aggregator Routing (`TELCOPAY` vs. `VOUCHERHUB`)

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/silver/int_transactions_enriched.sql`, `dbt_telcopay/models/gold/gold_daily_revenue.sql`, `ledger/client.py`

---

## 1. Dual-Aggregator Clearing Model

**TelcoPay Lakehouse** clears transactions for two distinct commercial entities within a unified lakehouse and general ledger:

1. **`TELCOPAY` (`organization_code = 'TELCOPAY'`)**:
   - Core B2B API switching platform serving enterprise partners (`ShopAgora Marketplace`, `PocketPay E-Wallet`, `QuickSwitch Remit`, `SkyBook Travel OTA`, `Koperasi Mitra Simulasi`, `TelcoPay Regional West`, `MiniMart Retail Mock`, `SwitchNet B2B Gateway`).
   - Posts unearned deposit liabilities to Account `2111` and gross revenue to Account `4110`.
2. **`VOUCHERHUB` (`organization_code = 'VOUCHERHUB'`)**:
   - Secondary reseller server platform serving retail kiosks (`VoucherKiosk 01` through `VoucherKiosk 13`).
   - Posts unearned reseller deposit liabilities to Account `2112` and gross revenue to Account `4115`.

Both streams are unified in `silver.int_transactions_enriched` while preserving `organization_code` through `gold.fact_transactions`, `gold.gold_daily_revenue`, and `quarantine.audit_eod_reconciliation`.

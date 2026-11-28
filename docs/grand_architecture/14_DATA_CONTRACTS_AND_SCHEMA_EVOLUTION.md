# RFC 14: Data Contracts & Schema Evolution

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/schema.yml`, `dbt_telcopay/models/bronze/src_raw.yml`

---

## 1. Source-to-Gold Schema Contracts

**TelcoPay Lakehouse** enforces 67 automated dbt data tests across Bronze, Silver, Quarantine, and Gold layers (`dbt_telcopay/models/schema.yml`):

- **Primary Key Uniqueness & Non-Nullability**:
  - `stg_transactions.tx_id`, `stg_voucherhub_transactions.tx_id`, `stg_biller_settlement.settlement_id`, `stg_bank_mutations.mutation_id`, `stg_ledger_postings.posting_id`, `dim_product.product_key`, `dim_organization.organization_key`, `dim_time.date_key`, `fact_transactions.tx_id`, `audit_eod_reconciliation.settlement_date`.
- **Accepted Value Contracts**:
  - `organization_code` $\in$ `['TELCOPAY', 'VOUCHERHUB']`
  - `recon_status` $\in$ `['RECONCILED', 'CRITICAL_VARIANCE']`
  - `anomaly_severity` $\in$ `['NORMAL', 'WARNING', 'CRITICAL_ANOMALY']`
  - `bank_code` $\in$ `['BNV', 'FCSB']`
  - `direction` $\in$ `['DEBIT', 'CREDIT']` (Ledger) and `['CR', 'DB']` (Bank mutations)

# RFC 04: Enterprise Master Data & Point-in-Time SCD Type 2 (`[effective_from, effective_to)`)

> **Status**: Ratified & Implemented  
> **Implementation**: `ledger/migrations/004..006`, `generator/simulators/master_api_service.py`, `dbt_telcopay/models/bronze/stg_master_data.sql`, `dbt_telcopay/models/silver/int_transactions_enriched.sql`

---

## 1. The Temporal Pricing Problem

In high-volume telecom clearing, wholesale carrier HPP (`hpp_biller`), commercial selling prices (`harga_jual`), and partner rebate tiers (`partner_tier`, `custom_rebate_pct`) change mid-month. Joining historical transactions against a static "current" lookup table corrupts prior-period gross margin and causes false reconciliation variances against historical ledger postings.

## 2. Upstream SCD Type 2 Master Schema (`004` to `006`)

PostgreSQL tables `public.master_products` and `public.master_partner_contracts` maintain full temporal version history:
- `valid_from TIMESTAMPTZ NOT NULL`
- `valid_to TIMESTAMPTZ NULL` (`NULL` indicates currently active version)
- `is_current BOOLEAN NOT NULL`
- `version_num INTEGER NOT NULL`
- Helper SQL functions `public.upsert_master_product_scd2(...)` and `public.upsert_partner_contract_scd2(...)` atomically close the prior active version (`valid_to = p_effective_at`, `is_current = FALSE`) and insert `version_num + 1`.

## 3. The `1970-01-01` Epoch Bootstrap Guard (`stg_master_data.sql`)

To guarantee that early-window or backdated transactions never fail a temporal join due to timestamp skew, `stg_master_data.sql` anchors Version 1 (`version_num = 1`) of every SKU and partner contract to the Unix epoch:
```sql
if(
    s.version_num = 1,
    toDateTime('1970-01-01 00:00:00'),
    argMax(s.valid_from, s._loaded_at)
) AS effective_from
```

## 4. Closed-Open `[effective_from, effective_to)` Temporal Join in Silver (`int_transactions_enriched.sql`)

`int_transactions_enriched.sql` resolves both product pricing and partner contracts at the exact `transaction_timestamp`:
```sql
FROM unioned_tx tx
LEFT JOIN m_prod
    ON upper(trim(tx.product_code)) = m_prod.sku_code
   AND tx.transaction_timestamp >= m_prod.effective_from
   AND tx.transaction_timestamp < m_prod.effective_to
LEFT JOIN m_ctr
    ON upper(trim(tx.partner_id)) = m_ctr.partner_code
   AND tx.transaction_timestamp >= m_ctr.effective_from
   AND tx.transaction_timestamp < m_ctr.effective_to
```
This guarantees that transactions before `2026-06-02 12:00:00` receive Version 1 pricing while transactions at or after `2026-06-02 12:00:00` receive Version 2 pricing.

{{
    config(
        materialized='view',
        schema='quarantine',
        tags=['4_quarantine_dlq']
    )
}}

/*
  transformation_failures.sql - Gate 2 Dimensional Enrichment Quarantine (DLQ)
  ============================================================================
  Captures Silver transactions that failed Point-in-Time SCD2 product lookup
  (`UNMAPPED_PRODUCT`) or all 5 levels of the Partner Tier Waterfall (`UNMAPPED_PARTNER`).
  Supports idempotent self-healing replay via `quarantine_replay.py` with `mutations_sync = 1`.
*/

WITH evaluated AS (
    SELECT
        *,
        arrayFilter(x -> x != '', [
            if(resolved_product_code = 'UNMAPPED_PRODUCT', 'UNMAPPED_PRODUCT', ''),
            if(resolved_tier = 'UNMAPPED_PARTNER', 'UNMAPPED_PARTNER', '')
        ]) AS error_reasons
    FROM {{ ref('int_transactions_enriched') }}
)

SELECT
    tx_id,
    transaction_id,
    reference_number,
    transaction_timestamp,
    transaction_date,
    organization_code,
    partner_id,
    partner_name,
    customer_id,
    customer_name,
    biller_code,
    msisdn,
    product_code,
    raw_product_name                                                        AS product_name,
    raw_product_category                                                    AS product_category,
    amount,
    customer_price,
    raw_hpp                                                                 AS hpp,
    wholesale_cost_hpp,
    mitra_fee,
    status_code,
    status,
    source_sheet_status,
    source_file_origin,
    voucher_code,
    ledger_journal_id,
    resolved_product_code,
    resolved_tier,
    tier_resolution_level,
    enrichment_status,
    error_reasons,
    length(error_reasons)                                                   AS error_count,
    now()                                                                   AS quarantined_at
FROM evaluated
WHERE length(error_reasons) > 0

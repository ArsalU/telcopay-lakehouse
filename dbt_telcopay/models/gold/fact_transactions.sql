{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='tx_id',
        schema='gold',
        engine='ReplacingMergeTree(_loaded_at)',
        partition_by='toYYYYMM(date_key)',
        order_by='(tx_id)',
        indexes=[
            {'name': 'idx_fact_tx_id', 'definition': 'tx_id TYPE bloom_filter(0.01) GRANULARITY 1'}
        ],
        post_hook="{% if execute and flags.WHICH in ['run', 'build'] and is_incremental() %}ALTER TABLE {{ this }} DELETE WHERE tx_id IN (SELECT tx_id FROM {{ ref('int_transactions_enriched') }} WHERE enrichment_status = 'RETRACTED') SETTINGS mutations_sync = 1{% endif %}",
        tags=['5_gold_marts']
    )
}}

/*
  fact_transactions.sql - Gold Star Schema Transaction Fact Table
  ===============================================================
  Partitioned by toYYYYMM(date_key) with primary identity tx_id.
  Joins to dim_product and dim_organization on active Point-in-Time SCD2 version
  at transaction_timestamp per Phase 2.2.
*/

SELECT
    t.tx_id                                                                 AS tx_id,
    t.transaction_id                                                        AS transaction_id,
    t.reference_number                                                      AS reference_number,
    t.transaction_date                                                      AS date_key,
    t.transaction_timestamp                                                 AS transaction_timestamp,
    if(p.product_key != 0, p.product_key, cityHash64(t.resolved_product_code)) AS product_key,
    if(o.organization_key != 0, o.organization_key, cityHash64(concat(t.organization_code, ':', t.partner_id))) AS organization_key,
    t.organization_code                                                     AS organization_code,
    t.partner_id                                                            AS partner_id,
    t.partner_name                                                          AS partner_name,
    t.customer_id                                                           AS customer_id,
    t.customer_name                                                         AS customer_name,
    t.biller_code                                                           AS biller_code,
    t.msisdn                                                                AS msisdn,
    t.resolved_product_code                                                 AS product_code,
    t.product_name                                                          AS product_name,
    t.product_category                                                      AS product_category,
    t.resolved_tier                                                         AS resolved_tier,
    t.tier_resolution_level                                                 AS tier_resolution_level,
    t.business_line                                                         AS business_line,
    t.tax_treatment                                                         AS tax_treatment,
    t.region                                                                AS region,
    t.product_version_num                                                   AS product_version_num,
    t.contract_version_num                                                  AS contract_version_num,
    toDecimal64(t.gross_revenue_idr, 2)                                     AS gross_revenue_idr,
    toDecimal64(t.customer_price, 2)                                        AS customer_price,
    toDecimal64(t.wholesale_cost_hpp, 2)                                    AS wholesale_cost_hpp,
    toDecimal64(t.resolved_hpp_idr, 2)                                      AS resolved_hpp_idr,
    toDecimal64(t.resolved_sell_price_idr, 2)                               AS resolved_sell_price_idr,
    toDecimal64(t.mitra_fee, 2)                                             AS mitra_fee,
    toDecimal64(t.net_margin_idr, 2)                                        AS net_margin_idr,
    t.voucher_code                                                          AS voucher_code,
    t.ledger_journal_id                                                     AS ledger_journal_id,
    t.status                                                                AS status,
    t.source_system                                                         AS source_system,
    t._source_file                                                          AS _source_file,
    t._source_row                                                           AS _source_row,
    t._loaded_at                                                            AS _loaded_at
FROM {{ ref('int_transactions_enriched') }} t
LEFT JOIN {{ ref('dim_product') }} p
    ON t.resolved_product_code = p.product_code
   AND t.transaction_timestamp >= p.effective_from
   AND t.transaction_timestamp < p.effective_to
LEFT JOIN {{ ref('dim_organization') }} o
    ON t.partner_id = o.partner_id
   AND t.transaction_timestamp >= o.effective_from
   AND t.transaction_timestamp < o.effective_to
WHERE t.enrichment_status = 'ENRICHED'
{{ incremental_date_filter('t.transaction_date') }}

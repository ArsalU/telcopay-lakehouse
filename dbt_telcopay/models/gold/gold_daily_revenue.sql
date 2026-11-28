{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='transaction_date',
        schema='gold',
        engine='ReplacingMergeTree(updated_at)',
        partition_by='toYYYYMM(transaction_date)',
        order_by='(transaction_date, organization_code, partner_id, resolved_tier, product_code)',
        tags=['5_gold_marts']
    )
}}

/*
  gold_daily_revenue.sql - Daily Revenue & Settlement Mart (Gold Layer)
  =====================================================================
  Aggregates daily revenue, wholesale COGS (HPP), partner fees, and PPN tax
  across both TELCOPAY and VOUCHERHUB.
  Uses CELLWAVE (CellWave Direct Carrier) for carrier direct routing rules.
*/

WITH daily_agg AS (
    SELECT
        f.date_key                                                          AS transaction_date,
        f.organization_code                                                 AS organization_code,
        f.partner_id                                                        AS partner_id,
        f.partner_name                                                      AS partner_name,
        f.resolved_tier                                                     AS resolved_tier,
        multiIf(
            positionCaseInsensitive(f.product_name, 'CELLWAVE') > 0
                AND f.business_line = '',
            'PPOB',
            f.business_line
        )                                                                   AS business_line,
        f.tax_treatment                                                     AS tax_treatment,
        f.biller_code                                                       AS biller_code,
        f.product_code                                                      AS product_code,
        f.product_name                                                      AS product_name,
        f.product_category                                                  AS product_category,
        toInt64(COUNT(*))                                                   AS transaction_count,
        toDecimal64(SUM(f.gross_revenue_idr), 2)                            AS gross_revenue_idr,
        toDecimal64(SUM(f.customer_price), 2)                               AS customer_price_total_idr,
        toDecimal64(SUM(f.wholesale_cost_hpp), 2)                           AS wholesale_cost_hpp,
        toDecimal64(SUM(f.resolved_hpp_idr), 2)                             AS resolved_hpp_total_idr,
        toDecimal64(SUM(f.mitra_fee), 2)                                    AS mitra_fee_idr,
        toDecimal64(SUM(f.net_margin_idr), 2)                               AS net_margin_idr,
        toUInt8(0)                                                          AS is_special_customer,
        toDecimal64(0, 2)                                                   AS special_harga_jual,
        toDecimal64(0, 2)                                                   AS amount_map
    FROM {{ ref('fact_transactions') }} AS f FINAL
    {{ incremental_where_clause('f.date_key') }}
    GROUP BY
        f.date_key,
        f.organization_code,
        f.partner_id,
        f.partner_name,
        f.resolved_tier,
        business_line,
        f.tax_treatment,
        f.biller_code,
        f.product_code,
        f.product_name,
        f.product_category
),

with_rev_inppn AS (
    SELECT
        *,
        {{ calc_settlement_rev_inppn_raw(
            type_mitra='business_line',
            type_bisnis='business_line',
            is_special_customer='(is_special_customer = 1)',
            special_harga_jual='special_harga_jual',
            product_id='product_code',
            amount_map='amount_map',
            transaction_count='transaction_count',
            total_gross_amount='gross_revenue_idr',
            total_customer_price='gross_revenue_idr'
        ) }}                                                                AS rev_inppn_raw
    FROM daily_agg
)

SELECT
    transaction_date,
    organization_code,
    partner_id,
    partner_name,
    resolved_tier,
    business_line,
    tax_treatment,
    biller_code,
    product_code,
    product_name,
    product_category,
    transaction_count,
    gross_revenue_idr,
    customer_price_total_idr,
    wholesale_cost_hpp,
    resolved_hpp_total_idr,
    mitra_fee_idr,
    net_margin_idr,
    toDecimal64(rev_inppn_raw, 2)                                           AS rev_inppn,
    toDecimal64(
        {{ calc_settlement_rev_exppn(
            rev_inppn_col='rev_inppn_raw',
            pajak='tax_treatment',
            date_col='transaction_date'
        ) }},
        2
    )                                                                       AS rev_exppn,
    now()                                                                   AS updated_at
FROM with_rev_inppn

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='year_month',
        schema='gold',
        engine='MergeTree()',
        order_by='(year_month, organization_code, product_code)',
        tags=['5_gold_marts']
    )
}}

/*
  gold_monthly_product_summary.sql - Executive Monthly Product & Carrier Performance Mart
  =======================================================================================
*/

WITH monthly_agg AS (
    SELECT
        toYYYYMM(s.transaction_date)                                        AS year_month,
        s.organization_code                                                 AS organization_code,
        s.biller_code                                                       AS biller_code,
        s.product_code                                                      AS product_code,
        s.product_name                                                      AS product_name,
        s.product_category                                                  AS product_category,
        toInt64(SUM(s.transaction_count))                                   AS transaction_count,
        toDecimal64(SUM(s.gross_revenue_idr), 2)                            AS gross_revenue_idr,
        toDecimal64(SUM(s.wholesale_cost_hpp), 2)                           AS wholesale_cost_hpp,
        toDecimal64(SUM(s.mitra_fee_idr), 2)                                AS mitra_fee_idr,
        toDecimal64(SUM(s.net_margin_idr), 2)                               AS net_margin_idr,
        toDecimal64(SUM(s.rev_inppn), 2)                                    AS rev_inppn,
        toDecimal64(SUM(s.rev_exppn), 2)                                    AS rev_exppn
    FROM {{ ref('gold_daily_revenue') }} s
    {% if is_incremental() and var('execution_date', none) is not none %}
    WHERE toYYYYMM(s.transaction_date) = toYYYYMM(toDate('{{ var("execution_date") }}'))
    {% else %}
    {{ incremental_where_clause('s.transaction_date') }}
    {% endif %}
    GROUP BY
        toYYYYMM(s.transaction_date),
        s.organization_code,
        s.biller_code,
        s.product_code,
        s.product_name,
        s.product_category
)

SELECT
    year_month,
    organization_code,
    biller_code,
    product_code,
    product_name,
    product_category,
    transaction_count,
    gross_revenue_idr,
    wholesale_cost_hpp,
    mitra_fee_idr,
    net_margin_idr,
    rev_inppn,
    rev_exppn,
    round(
        if(
            gross_revenue_idr > 0,
            (toFloat64(net_margin_idr) / toFloat64(gross_revenue_idr)) * 100.0,
            0.0
        ),
        2
    )                                                                       AS net_margin_pct,
    now()                                                                   AS updated_at
FROM monthly_agg

{{
    config(
        materialized='view',
        schema='quarantine',
        tags=['4_quarantine_dlq']
    )
}}

/*
  observability_gate.sql - Statistical Rolling Z-Score Volume & Revenue Gate
  ==========================================================================
  Monitors daily volume and gross revenue per organization_code (`TELCOPAY`, `VOUCHERHUB`)
  and flags statistical anomalies exceeding |Z| > 3.0.
*/

WITH daily_metrics AS (
    SELECT
        transaction_date,
        organization_code,
        toInt64(COUNT(*))                                                   AS daily_tx_count,
        toDecimal64(SUM(gross_revenue_idr), 2)                              AS daily_gross_revenue_idr,
        toDecimal64(SUM(wholesale_cost_hpp), 2)                             AS daily_wholesale_hpp_idr,
        toInt64(countIf(enrichment_status != 'ENRICHED'))                   AS quarantined_tx_count
    FROM {{ ref('int_transactions_enriched') }}
    GROUP BY
        transaction_date,
        organization_code
),

window_stats AS (
    SELECT
        *,
        avg(toFloat64(daily_tx_count)) OVER (PARTITION BY organization_code)        AS mean_tx_count,
        stddevPop(toFloat64(daily_tx_count)) OVER (PARTITION BY organization_code)  AS std_tx_count,
        avg(toFloat64(daily_gross_revenue_idr)) OVER (PARTITION BY organization_code) AS mean_revenue_idr,
        stddevPop(toFloat64(daily_gross_revenue_idr)) OVER (PARTITION BY organization_code) AS std_revenue_idr
    FROM daily_metrics
)

SELECT
    transaction_date,
    organization_code,
    daily_tx_count,
    daily_gross_revenue_idr,
    daily_wholesale_hpp_idr,
    quarantined_tx_count,
    round(
        if(std_tx_count > 0, abs(toFloat64(daily_tx_count) - mean_tx_count) / std_tx_count, 0.0),
        4
    )                                                                       AS volume_z_score,
    round(
        if(std_revenue_idr > 0, abs(toFloat64(daily_gross_revenue_idr) - mean_revenue_idr) / std_revenue_idr, 0.0),
        4
    )                                                                       AS revenue_z_score,
    multiIf(
        quarantined_tx_count > 0,
        'QUARANTINE_DETECTED',
        (std_tx_count > 0 AND abs(toFloat64(daily_tx_count) - mean_tx_count) / std_tx_count > 3.0)
            OR (std_revenue_idr > 0 AND abs(toFloat64(daily_gross_revenue_idr) - mean_revenue_idr) / std_revenue_idr > 3.0),
        'Z_SCORE_WARNING',
        'HEALTHY'
    )                                                                       AS observability_status,
    now()                                                                   AS evaluated_at
FROM window_stats

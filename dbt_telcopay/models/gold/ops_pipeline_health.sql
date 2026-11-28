{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='settlement_date',
        schema='gold',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(settlement_date)',
        tags=['6_reconciliation_audit']
    )
}}

/*
  ops_pipeline_health.sql - Consolidated Pipeline Health & Observability Mart (Phase 4b.6)
  ========================================================================================
  Tracks daily data volumes across Medallion layers (Raw, Silver, Gold, Quarantine),
  reconciliation status, open breaks, and data quality rates for Evidence.dev dashboards.
*/

WITH dates AS (
    SELECT DISTINCT transaction_date AS settlement_date
    FROM {{ ref('gold_daily_revenue') }}
    {{ incremental_where_clause('transaction_date') }}
),

gold_stats AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        SUM(transaction_count)                                              AS gold_transaction_count,
        SUM(gross_revenue_idr)                                              AS total_gross_revenue_idr,
        SUM(net_margin_idr)                                                 AS total_net_margin_idr
    FROM {{ ref('gold_daily_revenue') }}
    GROUP BY transaction_date
),

recon_stats AS (
    SELECT
        settlement_date,
        argMax(recon_status, audited_at)                                    AS recon_status,
        argMax(audited_at, audited_at)                                      AS last_reconciled_at
    FROM {{ ref('audit_eod_reconciliation') }}
    GROUP BY settlement_date
),

input_dlq AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        COUNT(*)                                                            AS input_quarantine_count
    FROM {{ ref('input_failures') }}
    GROUP BY transaction_date
),

transform_dlq AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        COUNT(*)                                                            AS transform_quarantine_count
    FROM {{ ref('transformation_failures') }}
    GROUP BY transaction_date
),

breaks_stats AS (
    SELECT
        settlement_date,
        countIf(status = 'open')                                            AS open_breaks_count,
        countIf(status = 'open' AND aging_bucket = '8+d')                   AS aged_breaks_critical_count
    FROM {{ ref('recon_breaks') }}
    GROUP BY settlement_date
)

SELECT
    d.settlement_date                                                       AS settlement_date,
    coalesce(g.gold_transaction_count, 0)                                   AS gold_transaction_count,
    coalesce(g.total_gross_revenue_idr, toDecimal64(0, 2))                  AS total_gross_revenue_idr,
    coalesce(g.total_net_margin_idr, toDecimal64(0, 2))                     AS total_net_margin_idr,
    coalesce(i.input_quarantine_count, 0)                                   AS input_quarantine_count,
    coalesce(t.transform_quarantine_count, 0)                               AS transform_quarantine_count,
    coalesce(b.open_breaks_count, 0)                                        AS open_breaks_count,
    coalesce(b.aged_breaks_critical_count, 0)                               AS aged_breaks_critical_count,
    coalesce(r.recon_status, 'UNAUDITED')                                   AS recon_status,
    coalesce(r.last_reconciled_at, now64(6))                                AS last_reconciled_at,
    now()                                                                   AS _loaded_at
FROM dates d
LEFT JOIN gold_stats g ON d.settlement_date = g.settlement_date
LEFT JOIN recon_stats r ON d.settlement_date = r.settlement_date
LEFT JOIN input_dlq i ON d.settlement_date = i.settlement_date
LEFT JOIN transform_dlq t ON d.settlement_date = t.settlement_date
LEFT JOIN breaks_stats b ON d.settlement_date = b.settlement_date

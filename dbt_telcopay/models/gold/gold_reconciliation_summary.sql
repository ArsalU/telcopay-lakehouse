{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='(settlement_date)',
        tags=['6_reconciliation_audit']
    )
}}

/*
  gold_reconciliation_summary.sql - Executive 5-Leg Clearing & DLQ Health Mart
  ============================================================================
  Combines the latest 5-Leg EOD financial conservation snapshot (`audit_eod_latest`)
  with Gate 1 (`input_failures`) and Gate 2 (`transformation_failures`) quarantine metrics.
*/

WITH gate1_daily AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        toInt64(COUNT(*))                                                   AS gate1_input_failure_rows,
        toDecimal64(SUM(amount), 2)                                         AS gate1_input_failure_idr
    FROM {{ ref('input_failures') }}
    GROUP BY transaction_date
),

gate2_daily AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        toInt64(COUNT(*))                                                   AS gate2_transform_failure_rows,
        toDecimal64(SUM(amount), 2)                                         AS gate2_transform_failure_idr
    FROM {{ ref('transformation_failures') }}
    GROUP BY transaction_date
)

SELECT
    a.settlement_date                                                       AS settlement_date,
    a.recon_status                                                          AS recon_status,
    a.leg1_ledger_revenue_idr                                               AS leg1_ledger_revenue_idr,
    a.leg1_telcopay_revenue_idr                                             AS leg1_telcopay_revenue_idr,
    a.leg1_voucherhub_revenue_idr                                           AS leg1_voucherhub_revenue_idr,
    a.leg1_ledger_cogs_hpp_idr                                              AS leg1_ledger_cogs_hpp_idr,
    a.leg1_ledger_net_cash_idr                                              AS leg1_ledger_net_cash_idr,
    a.leg2_gold_tx_count                                                    AS leg2_gold_tx_count,
    a.leg2_gold_revenue_idr                                                 AS leg2_gold_revenue_idr,
    a.leg2_gold_cogs_hpp_idr                                                AS leg2_gold_cogs_hpp_idr,
    a.leg3_biller_tx_count                                                  AS leg3_biller_tx_count,
    a.leg3_biller_deducted_hpp_idr                                          AS leg3_biller_deducted_hpp_idr,
    a.leg4_bank_partner_topup_cr_idr                                        AS leg4_bank_partner_topup_cr_idr,
    a.leg4_bank_biller_replenish_db_idr                                     AS leg4_bank_biller_replenish_db_idr,
    a.leg4_bank_net_cash_idr                                                AS leg4_bank_net_cash_idr,
    a.leg5_confirmed_biller_topup_idr                                       AS leg5_confirmed_biller_topup_idr,
    a.variance_ledger_vs_gold_rev_idr                                       AS variance_ledger_vs_gold_rev_idr,
    a.variance_gold_vs_biller_hpp_idr                                       AS variance_gold_vs_biller_hpp_idr,
    a.variance_ledger_vs_bank_cash_idr                                      AS variance_ledger_vs_bank_cash_idr,
    a.variance_bank_vs_biller_topup_idr                                     AS variance_bank_vs_biller_topup_idr,
    a.variance_gold_vs_biller_tx_count                                      AS variance_gold_vs_biller_tx_count,
    coalesce(g1.gate1_input_failure_rows, toInt64(0))                       AS gate1_input_failure_rows,
    coalesce(g1.gate1_input_failure_idr, toDecimal64(0, 2))                 AS gate1_input_failure_idr,
    coalesce(g2.gate2_transform_failure_rows, toInt64(0))                   AS gate2_transform_failure_rows,
    coalesce(g2.gate2_transform_failure_idr, toDecimal64(0, 2))             AS gate2_transform_failure_idr,
    a.audited_at                                                            AS audited_at
FROM {{ ref('audit_eod_latest') }} a
LEFT JOIN gate1_daily g1 ON a.settlement_date = g1.settlement_date
LEFT JOIN gate2_daily g2 ON a.settlement_date = g2.settlement_date

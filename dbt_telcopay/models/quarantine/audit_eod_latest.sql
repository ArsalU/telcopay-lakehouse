{{
    config(
        materialized='view',
        schema='quarantine',
        tags=['6_reconciliation_audit']
    )
}}

/*
  audit_eod_latest.sql - Latest 5-Leg EOD Reconciliation Snapshot View
  ====================================================================
  Uses ClickHouse's deterministic argMax(col, audited_at) grouped by settlement_date
  over quarantine.audit_eod_reconciliation (enforcing Guardrail 3: never anyLast()).
*/

SELECT
    r.settlement_date                                                       AS settlement_date,
    argMax(r.recon_status, r.audited_at)                                    AS recon_status,

    -- Leg 1: PostgreSQL Double-Entry Ledger
    argMax(r.leg1_ledger_revenue_idr, r.audited_at)                         AS leg1_ledger_revenue_idr,
    argMax(r.leg1_telcopay_revenue_idr, r.audited_at)                       AS leg1_telcopay_revenue_idr,
    argMax(r.leg1_voucherhub_revenue_idr, r.audited_at)                     AS leg1_voucherhub_revenue_idr,
    argMax(r.leg1_ledger_cogs_hpp_idr, r.audited_at)                        AS leg1_ledger_cogs_hpp_idr,
    argMax(r.leg1_ledger_cash_in_idr, r.audited_at)                         AS leg1_ledger_cash_in_idr,
    argMax(r.leg1_ledger_cash_out_idr, r.audited_at)                        AS leg1_ledger_cash_out_idr,
    argMax(r.leg1_ledger_net_cash_idr, r.audited_at)                        AS leg1_ledger_net_cash_idr,

    -- Leg 2: ClickHouse Gold Lakehouse
    argMax(r.leg2_gold_tx_count, r.audited_at)                              AS leg2_gold_tx_count,
    argMax(r.leg2_gold_revenue_idr, r.audited_at)                           AS leg2_gold_revenue_idr,
    argMax(r.leg2_gold_telcopay_rev_idr, r.audited_at)                      AS leg2_gold_telcopay_rev_idr,
    argMax(r.leg2_gold_voucherhub_rev_idr, r.audited_at)                    AS leg2_gold_voucherhub_rev_idr,
    argMax(r.leg2_gold_cogs_hpp_idr, r.audited_at)                          AS leg2_gold_cogs_hpp_idr,

    -- Leg 3: CoreTelco Carrier SFTP Settlement
    argMax(r.leg3_biller_tx_count, r.audited_at)                            AS leg3_biller_tx_count,
    argMax(r.leg3_biller_deducted_hpp_idr, r.audited_at)                    AS leg3_biller_deducted_hpp_idr,

    -- Leg 4: BNV + FCSB Bank Mutations
    argMax(r.leg4_bank_mutation_count, r.audited_at)                        AS leg4_bank_mutation_count,
    argMax(r.leg4_bank_partner_topup_cr_idr, r.audited_at)                  AS leg4_bank_partner_topup_cr_idr,
    argMax(r.leg4_bank_biller_replenish_db_idr, r.audited_at)               AS leg4_bank_biller_replenish_db_idr,
    argMax(r.leg4_bank_bnv_net_cash_idr, r.audited_at)                      AS leg4_bank_bnv_net_cash_idr,
    argMax(r.leg4_bank_fcsb_net_cash_idr, r.audited_at)                     AS leg4_bank_fcsb_net_cash_idr,
    argMax(r.leg4_bank_net_cash_idr, r.audited_at)                          AS leg4_bank_net_cash_idr,

    -- Leg 5: Confirmed Biller Topup Replenishments
    argMax(r.leg5_confirmation_count, r.audited_at)                         AS leg5_confirmation_count,
    argMax(r.leg5_confirmed_biller_topup_idr, r.audited_at)                 AS leg5_confirmed_biller_topup_idr,

    -- 4 Cross-System Variance Vectors
    argMax(r.variance_ledger_vs_gold_rev_idr, r.audited_at)                 AS variance_ledger_vs_gold_rev_idr,
    argMax(r.variance_gold_vs_biller_hpp_idr, r.audited_at)                 AS variance_gold_vs_biller_hpp_idr,
    argMax(r.variance_ledger_vs_bank_cash_idr, r.audited_at)                AS variance_ledger_vs_bank_cash_idr,
    argMax(r.variance_bank_vs_biller_topup_idr, r.audited_at)               AS variance_bank_vs_biller_topup_idr,
    argMax(r.variance_gold_vs_biller_tx_count, r.audited_at)                AS variance_gold_vs_biller_tx_count,

    max(r.audited_at)                                                       AS audited_at
FROM {{ ref('audit_eod_reconciliation') }} r
GROUP BY r.settlement_date

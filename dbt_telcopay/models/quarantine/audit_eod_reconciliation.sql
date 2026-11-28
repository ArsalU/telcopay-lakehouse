{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        schema='quarantine',
        engine='MergeTree()',
        order_by='(settlement_date, audited_at)',
        tags=['6_reconciliation_audit']
    )
}}

/*
  audit_eod_reconciliation.sql - 5-Leg End-of-Day Financial Conservation Engine
  ==============================================================================
  Append-only audit log reconciling 5 independent financial legs per settlement_date:
    Leg 1 (PostgreSQL Double-Entry Ledger):
      - Net Posted Revenue (COA 4110 TELCOPAY + COA 4115 VOUCHERHUB)
      - Net Posted COGS / HPP (COA 5110)
      - Net Bank Cash Movement (COA 1111 BNV + COA 1112 FCSB)
    Leg 2 (ClickHouse Gold Lakehouse):
      - Gross Revenue & Wholesale Cost HPP across TELCOPAY + VOUCHERHUB (`fact_transactions` / `gold_daily_revenue`)
    Leg 3 (CoreTelco Carrier SFTP Settlement CSV):
      - Total `wholesale_deducted_idr` from `stg_biller_settlement`
    Leg 4 (BNV Indonesian & FCSB English MCM Bank Statements):
      - Partner Top-Up Credits (`PARTNER_TOPUP`) minus Biller Replenishment Debits (`BILLER_REPLENISH`)
    Leg 5 (Master Biller Topup Confirmations):
      - Confirmed upstream carrier prepaid inventory replenishment wires (`master_biller_topup_confirmations`)

  Sets `recon_status = 'RECONCILED'` iff all 4 cross-system variance vectors equal 0.00 IDR;
  otherwise sets `recon_status = 'CRITICAL_VARIANCE'`.
*/

WITH leg1_ledger AS (
    SELECT
        effective_date                                                      AS settlement_date,
        toDecimal64(sumIf(if(direction = 'CREDIT', amount, -amount), account_code IN ('4110', '4115', '4120') AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_1_'))), 2) AS leg1_ledger_revenue_idr,
        toDecimal64(sumIf(if(direction = 'CREDIT', amount, -amount), account_code = '4110' AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_1_'))), 2) AS leg1_telcopay_revenue_idr,
        toDecimal64(sumIf(if(direction = 'CREDIT', amount, -amount), account_code = '4115' AND origin != 'RECON_ADJUSTMENT'), 2) AS leg1_voucherhub_revenue_idr,
        toDecimal64(sumIf(if(direction = 'DEBIT', amount, -amount), account_code = '5110' AND origin != 'RECON_ADJUSTMENT'), 2) AS leg1_ledger_cogs_hpp_idr,
        toDecimal64(sumIf(amount, account_code IN ('1111', '1112') AND direction = 'DEBIT' AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_3_'))), 2) AS leg1_ledger_cash_in_idr,
        toDecimal64(sumIf(amount, account_code IN ('1111', '1112') AND direction = 'CREDIT' AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_3_'))), 2) AS leg1_ledger_cash_out_idr,
        toDecimal64(sumIf(if(direction = 'DEBIT', amount, -amount), account_code IN ('1111', '1112') AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_3_'))), 2) AS leg1_ledger_net_cash_idr
    FROM {{ ref('stg_ledger_postings') }}
    WHERE status IN ('POSTED', 'REVERSED')
    GROUP BY effective_date
),

leg2_gold AS (
    SELECT
        transaction_date                                                    AS settlement_date,
        toInt64(SUM(transaction_count))                                     AS leg2_gold_tx_count,
        toDecimal64(SUM(gross_revenue_idr), 2)                              AS leg2_gold_revenue_idr,
        toDecimal64(sumIf(gross_revenue_idr, organization_code = 'TELCOPAY'), 2) AS leg2_gold_telcopay_rev_idr,
        toDecimal64(sumIf(gross_revenue_idr, organization_code = 'VOUCHERHUB'), 2) AS leg2_gold_voucherhub_rev_idr,
        toDecimal64(SUM(wholesale_cost_hpp), 2)                             AS leg2_gold_cogs_hpp_idr
    FROM {{ ref('gold_daily_revenue') }}
    GROUP BY transaction_date
),

leg3_biller AS (
    SELECT
        settlement_date,
        toInt64(countIf(biller_status IN ('SETTLED', 'SUCCESS')))           AS leg3_biller_tx_count,
        toDecimal64(sumIf(wholesale_deducted_idr, biller_status IN ('SETTLED', 'SUCCESS')), 2) AS leg3_biller_deducted_hpp_idr
    FROM {{ ref('stg_biller_settlement') }}
    GROUP BY settlement_date
),

leg4_bank AS (
    SELECT
        settlement_date,
        toInt64(COUNT(*))                                                   AS leg4_bank_mutation_count,
        toDecimal64(sumIf(amount_idr, direction = 'CR' AND mutation_category = 'PARTNER_TOPUP'), 2) AS leg4_bank_partner_topup_cr_idr,
        toDecimal64(sumIf(amount_idr, direction = 'DB' AND mutation_category = 'BILLER_REPLENISH'), 2) AS leg4_bank_biller_replenish_db_idr,
        toDecimal64(sumIf(if(direction = 'CR', amount_idr, -amount_idr), bank_code = 'BNV'), 2) AS leg4_bank_bnv_net_cash_idr,
        toDecimal64(sumIf(if(direction = 'CR', amount_idr, -amount_idr), bank_code = 'FCSB'), 2) AS leg4_bank_fcsb_net_cash_idr,
        toDecimal64(sumIf(if(direction = 'CR', amount_idr, -amount_idr), 1 = 1), 2) AS leg4_bank_net_cash_idr
    FROM {{ ref('stg_bank_mutations') }}
    GROUP BY settlement_date
),

leg5_dedup AS (
    SELECT
        settlement_date,
        confirmation_id,
        toDecimal64(argMax(confirmed_topup_idr, _loaded_at), 2)             AS confirmed_topup_idr
    FROM raw.master_biller_topup_confirmations
    GROUP BY
        settlement_date,
        confirmation_id
),

leg5_confirmations AS (
    SELECT
        settlement_date,
        toInt64(COUNT(*))                                                   AS leg5_confirmation_count,
        toDecimal64(SUM(confirmed_topup_idr), 2)                            AS leg5_confirmed_biller_topup_idr
    FROM leg5_dedup
    GROUP BY settlement_date
),

all_dates AS (
    SELECT settlement_date FROM leg1_ledger
    UNION DISTINCT
    SELECT settlement_date FROM leg2_gold
    UNION DISTINCT
    SELECT settlement_date FROM leg3_biller
    UNION DISTINCT
    SELECT settlement_date FROM leg4_bank
    UNION DISTINCT
    SELECT settlement_date FROM leg5_confirmations
),

assembled AS (
    SELECT
        d.settlement_date                                                   AS settlement_date,

        -- Leg 1: PostgreSQL Double-Entry Ledger
        coalesce(l1.leg1_ledger_revenue_idr, toDecimal64(0, 2))             AS leg1_ledger_revenue_idr,
        coalesce(l1.leg1_telcopay_revenue_idr, toDecimal64(0, 2))           AS leg1_telcopay_revenue_idr,
        coalesce(l1.leg1_voucherhub_revenue_idr, toDecimal64(0, 2))         AS leg1_voucherhub_revenue_idr,
        coalesce(l1.leg1_ledger_cogs_hpp_idr, toDecimal64(0, 2))            AS leg1_ledger_cogs_hpp_idr,
        coalesce(l1.leg1_ledger_cash_in_idr, toDecimal64(0, 2))             AS leg1_ledger_cash_in_idr,
        coalesce(l1.leg1_ledger_cash_out_idr, toDecimal64(0, 2))            AS leg1_ledger_cash_out_idr,
        coalesce(l1.leg1_ledger_net_cash_idr, toDecimal64(0, 2))            AS leg1_ledger_net_cash_idr,

        -- Leg 2: ClickHouse Gold Lakehouse
        coalesce(l2.leg2_gold_tx_count, toInt64(0))                         AS leg2_gold_tx_count,
        coalesce(l2.leg2_gold_revenue_idr, toDecimal64(0, 2))               AS leg2_gold_revenue_idr,
        coalesce(l2.leg2_gold_telcopay_rev_idr, toDecimal64(0, 2))          AS leg2_gold_telcopay_rev_idr,
        coalesce(l2.leg2_gold_voucherhub_rev_idr, toDecimal64(0, 2))        AS leg2_gold_voucherhub_rev_idr,
        coalesce(l2.leg2_gold_cogs_hpp_idr, toDecimal64(0, 2))              AS leg2_gold_cogs_hpp_idr,

        -- Leg 3: CoreTelco Carrier SFTP Settlement
        coalesce(l3.leg3_biller_tx_count, toInt64(0))                       AS leg3_biller_tx_count,
        coalesce(l3.leg3_biller_deducted_hpp_idr, toDecimal64(0, 2))        AS leg3_biller_deducted_hpp_idr,

        -- Leg 4: BNV + FCSB Bank Mutations
        coalesce(l4.leg4_bank_mutation_count, toInt64(0))                   AS leg4_bank_mutation_count,
        coalesce(l4.leg4_bank_partner_topup_cr_idr, toDecimal64(0, 2))      AS leg4_bank_partner_topup_cr_idr,
        coalesce(l4.leg4_bank_biller_replenish_db_idr, toDecimal64(0, 2))   AS leg4_bank_biller_replenish_db_idr,
        coalesce(l4.leg4_bank_bnv_net_cash_idr, toDecimal64(0, 2))          AS leg4_bank_bnv_net_cash_idr,
        coalesce(l4.leg4_bank_fcsb_net_cash_idr, toDecimal64(0, 2))         AS leg4_bank_fcsb_net_cash_idr,
        coalesce(l4.leg4_bank_net_cash_idr, toDecimal64(0, 2))              AS leg4_bank_net_cash_idr,

        -- Leg 5: Confirmed Biller Topup Replenishments
        coalesce(l5.leg5_confirmation_count, toInt64(0))                    AS leg5_confirmation_count,
        coalesce(l5.leg5_confirmed_biller_topup_idr, toDecimal64(0, 2))     AS leg5_confirmed_biller_topup_idr

    FROM all_dates d
    LEFT JOIN leg1_ledger l1 ON d.settlement_date = l1.settlement_date
    LEFT JOIN leg2_gold l2 ON d.settlement_date = l2.settlement_date
    LEFT JOIN leg3_biller l3 ON d.settlement_date = l3.settlement_date
    LEFT JOIN leg4_bank l4 ON d.settlement_date = l4.settlement_date
    LEFT JOIN leg5_confirmations l5 ON d.settlement_date = l5.settlement_date
)

SELECT
    settlement_date,
    leg1_ledger_revenue_idr,
    leg1_telcopay_revenue_idr,
    leg1_voucherhub_revenue_idr,
    leg1_ledger_cogs_hpp_idr,
    leg1_ledger_cash_in_idr,
    leg1_ledger_cash_out_idr,
    leg1_ledger_net_cash_idr,

    leg2_gold_tx_count,
    leg2_gold_revenue_idr,
    leg2_gold_telcopay_rev_idr,
    leg2_gold_voucherhub_rev_idr,
    leg2_gold_cogs_hpp_idr,

    leg3_biller_tx_count,
    leg3_biller_deducted_hpp_idr,

    leg4_bank_mutation_count,
    leg4_bank_partner_topup_cr_idr,
    leg4_bank_biller_replenish_db_idr,
    leg4_bank_bnv_net_cash_idr,
    leg4_bank_fcsb_net_cash_idr,
    leg4_bank_net_cash_idr,

    leg5_confirmation_count,
    leg5_confirmed_biller_topup_idr,

    -- 4 Deterministic Cross-System Variance Vectors
    toDecimal64(leg1_ledger_revenue_idr - leg2_gold_revenue_idr, 2)         AS variance_ledger_vs_gold_rev_idr,
    toDecimal64(leg2_gold_cogs_hpp_idr - leg3_biller_deducted_hpp_idr, 2)   AS variance_gold_vs_biller_hpp_idr,
    toDecimal64(leg1_ledger_net_cash_idr - leg4_bank_net_cash_idr, 2)       AS variance_ledger_vs_bank_cash_idr,
    toDecimal64(leg4_bank_biller_replenish_db_idr - leg5_confirmed_biller_topup_idr, 2) AS variance_bank_vs_biller_topup_idr,
    toInt64(leg2_gold_tx_count - leg3_biller_tx_count)                      AS variance_gold_vs_biller_tx_count,

    if(
        abs(toDecimal64(leg1_ledger_revenue_idr - leg2_gold_revenue_idr, 2)) <= {{ recon_tolerance_expr() }}
        AND abs(toDecimal64(leg2_gold_cogs_hpp_idr - leg3_biller_deducted_hpp_idr, 2)) <= {{ recon_tolerance_expr() }}
        AND abs(toDecimal64(leg1_ledger_net_cash_idr - leg4_bank_net_cash_idr, 2)) <= {{ recon_tolerance_expr() }}
        AND abs(toDecimal64(leg4_bank_biller_replenish_db_idr - leg5_confirmed_biller_topup_idr, 2)) <= {{ recon_tolerance_expr() }}
        AND abs(toDecimal64(leg2_gold_tx_count - leg3_biller_tx_count, 2)) <= {{ recon_tolerance_expr() }},
        'RECONCILED',
        'CRITICAL_VARIANCE'
    )                                                                       AS recon_status,
    now64(6)                                                                AS audited_at
FROM assembled
{{ incremental_where_clause('settlement_date') }}

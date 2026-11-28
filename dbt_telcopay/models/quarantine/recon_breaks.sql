{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='break_id',
        partition_by='toYYYYMM(settlement_date)',
        schema='quarantine',
        engine='ReplacingMergeTree(recorded_at)',
        order_by='(settlement_date, leg_id, break_id)',
        tags=['6_reconciliation_audit']
    )
}}

/*
  recon_breaks.sql - Declarative Break Mart (Phase 4b.1)
  ======================================================
  Evaluates all 5 clearing legs declared in recon/legs.yaml via the `recon_leg` macro
  using `var('recon_tolerance_idr')`. Preserves `first_seen_at` across incremental merges
  and joins lifecycle statuses from `ops.recon_break_events`.
*/

WITH leg1_breaks AS (
    {{
        recon_leg(
            leg_id='leg_1_revenue',
            left_model='stg_ledger_postings',
            right_model='gold_daily_revenue',
            join_key='settlement_date',
            left_measure_expr="sumIf(if(direction = 'CREDIT', amount, -amount), account_code IN ('4110', '4115', '4120'))",
            right_measure_expr='SUM(gross_revenue_idr)',
            left_label='ledger_revenue_idr',
            right_label='gold_revenue_idr',
            direction_left='LEDGER_SURPLUS',
            direction_right='LAKEHOUSE_SURPLUS',
            reason_code='AMOUNT_MISMATCH',
            left_key='effective_date',
            right_key='transaction_date',
            left_where="status IN ('POSTED', 'REVERSED') AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_1_'))"
        )
    }}
),

leg2_breaks AS (
    {{
        recon_leg(
            leg_id='leg_2_wholesale_cogs',
            left_model='gold_daily_revenue',
            right_model='stg_biller_settlement',
            join_key='settlement_date',
            left_measure_expr='SUM(wholesale_cost_hpp)',
            right_measure_expr="sumIf(wholesale_deducted_idr, biller_status IN ('SETTLED', 'SUCCESS'))",
            left_label='gold_cogs_hpp_idr',
            right_label='biller_deducted_hpp_idr',
            direction_left='GOLD_COGS_EXCESS',
            direction_right='CARRIER_SETTLEMENT_EXCESS',
            reason_code='PRICE_MISMATCH',
            left_key='transaction_date',
            right_key='settlement_date'
        )
    }}
),

leg3_breaks AS (
    {{
        recon_leg(
            leg_id='leg_3_bank_cash',
            left_model='stg_ledger_postings',
            right_model='stg_bank_mutations',
            join_key='settlement_date',
            left_measure_expr="sumIf(if(direction = 'DEBIT', amount, -amount), account_code IN ('1111', '1112'))",
            right_measure_expr="sumIf(if(direction = 'CR', amount_idr, -amount_idr), 1 = 1)",
            left_label='ledger_net_cash_idr',
            right_label='bank_net_cash_idr',
            direction_left='LEDGER_CASH_SURPLUS',
            direction_right='BANK_STATEMENT_SURPLUS',
            reason_code='TIMING',
            left_key='effective_date',
            right_key='settlement_date',
            left_where="status IN ('POSTED', 'REVERSED') AND (origin != 'RECON_ADJUSTMENT' OR startsWith(idempotency_key, 'ADJ_RECON_leg_3_'))"
        )
    }}
),

leg4_breaks AS (
    {{
        recon_leg(
            leg_id='leg_4_biller_replenishment',
            left_model='stg_bank_mutations',
            right_model='master_biller_topup_confirmations',
            join_key='settlement_date',
            left_measure_expr="sumIf(amount_idr, direction = 'DB' AND mutation_category = 'BILLER_REPLENISH')",
            right_measure_expr='SUM(confirmed_topup_idr)',
            left_label='bank_biller_replenish_idr',
            right_label='confirmed_biller_topup_idr',
            direction_left='BANK_DEBIT_UNCONFIRMED',
            direction_right='CONFIRMATION_WITHOUT_DEBIT',
            reason_code='UNEXPLAINED',
            left_key='settlement_date',
            right_key='settlement_date',
            right_is_source=true,
            right_dedup_key='confirmation_id',
            right_dedup_val='confirmed_topup_idr'
        )
    }}
),

leg5_breaks AS (
    {{
        recon_leg(
            leg_id='leg_5_transaction_volume',
            left_model='gold_daily_revenue',
            right_model='stg_biller_settlement',
            join_key='settlement_date',
            left_measure_expr='SUM(transaction_count)',
            right_measure_expr="countIf(biller_status IN ('SETTLED', 'SUCCESS'))",
            left_label='gold_tx_count',
            right_label='biller_tx_count',
            direction_left='MISSING_IN_BILLER',
            direction_right='UNRECORDED_TOPUP',
            reason_code='VOLUME_MISMATCH',
            left_key='transaction_date',
            right_key='settlement_date'
        )
    }}
),

active_breaks AS (
    SELECT * FROM leg1_breaks
    UNION ALL
    SELECT * FROM leg2_breaks
    UNION ALL
    SELECT * FROM leg3_breaks
    UNION ALL
    SELECT * FROM leg4_breaks
    UNION ALL
    SELECT * FROM leg5_breaks
),

latest_break_events AS (
    SELECT
        break_id,
        argMax(to_status, tuple(created_at, event_id)) AS latest_event_status
    FROM ops.recon_break_events
    GROUP BY break_id
),

keyed_active AS (
    SELECT
        toString(cityHash64(concat(b.leg_id, ':', toString(b.settlement_date), ':', b.grain_key))) AS break_id,
        b.leg_id                                                            AS leg_id,
        b.settlement_date                                                   AS settlement_date,
        b.grain_key                                                         AS grain_key,
        b.left_value                                                        AS left_value,
        b.right_value                                                       AS right_value,
        b.variance_idr                                                      AS variance_idr,
        b.direction_label                                                   AS direction_label,
        b.reason_code                                                       AS reason_code
    FROM active_breaks b
)
{% if is_incremental() %},

prior_breaks AS (
    SELECT
        break_id,
        argMax(leg_id, recorded_at)                                         AS leg_id,
        argMax(settlement_date, recorded_at)                                AS settlement_date,
        argMax(grain_key, recorded_at)                                      AS grain_key,
        argMax(left_value, recorded_at)                                     AS left_value,
        argMax(right_value, recorded_at)                                    AS right_value,
        argMax(variance_idr, recorded_at)                                   AS variance_idr,
        argMax(direction_label, recorded_at)                                AS direction_label,
        argMax(reason_code, recorded_at)                                    AS reason_code,
        argMax(first_seen_at, recorded_at)                                  AS first_seen_at,
        argMax(status, recorded_at)                                         AS prior_status
    FROM {{ this }}
    GROUP BY break_id
),

reconciled_closures AS (
    SELECT
        p.break_id                                                          AS break_id,
        p.leg_id                                                            AS leg_id,
        p.settlement_date                                                   AS settlement_date,
        p.grain_key                                                         AS grain_key,
        p.left_value                                                        AS left_value,
        p.right_value                                                       AS right_value,
        toDecimal64(0, 2)                                                   AS variance_idr,
        p.direction_label                                                   AS direction_label,
        p.reason_code                                                       AS reason_code,
        p.first_seen_at                                                     AS first_seen_at,
        toUInt32(dateDiff('day', p.settlement_date, today()))               AS age_days,
        multiIf(
            dateDiff('day', p.settlement_date, today()) <= 1, '0-1d',
            dateDiff('day', p.settlement_date, today()) <= 3, '2-3d',
            dateDiff('day', p.settlement_date, today()) <= 7, '4-7d',
            '8+d'
        )                                                                   AS aging_bucket,
        if(
            coalesce(e.latest_event_status, '') != '',
            e.latest_event_status,
            if(p.prior_status IN ('explained', 'adjusted', 'written_off'), p.prior_status, 'adjusted')
        )                                                                   AS status,
        now64(6)                                                            AS recorded_at
    FROM prior_breaks p
    LEFT JOIN latest_break_events e ON p.break_id = e.break_id
    WHERE p.break_id NOT IN (SELECT break_id FROM keyed_active)
)
{% endif %}

SELECT
    k.break_id                                                              AS break_id,
    k.leg_id                                                                AS leg_id,
    k.settlement_date                                                       AS settlement_date,
    k.grain_key                                                             AS grain_key,
    k.left_value                                                            AS left_value,
    k.right_value                                                           AS right_value,
    k.variance_idr                                                          AS variance_idr,
    k.direction_label                                                       AS direction_label,
    k.reason_code                                                           AS reason_code,
    {% if is_incremental() %}
    if(
        coalesce(prev.first_seen_at, toDateTime(0)) > toDateTime('1970-01-02 00:00:00'),
        prev.first_seen_at,
        now()
    )                                                                       AS first_seen_at,
    {% else %}
    now()                                                                   AS first_seen_at,
    {% endif %}
    toUInt32(dateDiff('day', k.settlement_date, today()))                   AS age_days,
    multiIf(
        dateDiff('day', k.settlement_date, today()) <= 1, '0-1d',
        dateDiff('day', k.settlement_date, today()) <= 3, '2-3d',
        dateDiff('day', k.settlement_date, today()) <= 7, '4-7d',
        '8+d'
    )                                                                       AS aging_bucket,
    if(coalesce(e.latest_event_status, '') != '', e.latest_event_status, 'open') AS status,
    now64(6)                                                                AS recorded_at
FROM keyed_active k
LEFT JOIN latest_break_events e ON k.break_id = e.break_id
{% if is_incremental() %}
LEFT JOIN prior_breaks prev ON k.break_id = prev.break_id

UNION ALL

SELECT * FROM reconciled_closures
{% endif %}

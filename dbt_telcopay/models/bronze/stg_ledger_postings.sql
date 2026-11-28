{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='posting_id',
        schema='raw',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(posting_id, effective_date, journal_id)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_ledger_postings.sql - Source 1 (Financial Double-Entry Book-of-Record Postings)
  ===================================================================================
  Stages immutable PostgreSQL double-entry ledger postings (journal_entries + postings + accounts)
  for Leg 1 End-of-Day financial conservation checks.
  Deduplicates non-tender rows via key-ordered ORDER BY ... LIMIT 1 BY (external-sort bounded)
  and aggregates PAYMENT_TENDER split-payment legs to one row per journal_id per Phase 2.3.
*/

WITH regular_postings AS (
    SELECT
        s.posting_id                                                            AS posting_id,
        s.journal_id                                                            AS journal_id,
        s.effective_date                                                        AS effective_date,
        s.idempotency_key                                                       AS idempotency_key,
        s.reference_id                                                          AS reference_id,
        s.event_type                                                            AS event_type,
        s.organization_code                                                     AS organization_code,
        s.partner_code                                                          AS partner_code,
        s.status                                                                AS status,
        s.account_code                                                          AS account_code,
        s.account_name                                                          AS account_name,
        s.account_type                                                          AS account_type,
        s.normal_balance                                                        AS normal_balance,
        s.direction                                                             AS direction,
        toDecimal64(s.amount, 2)                                                AS amount,
        toDecimal64(s.signed_amount, 2)                                         AS signed_amount,
        toDecimal64(s.amount, 2)                                                AS tender_amount_idr,
        [s.account_code]                                                        AS payment_method,
        s.origin                                                                AS origin,
        s.created_at                                                            AS created_at,
        s._source_file                                                          AS _source_file,
        s._source_row                                                           AS _source_row,
        s._file_sha256                                                          AS _file_sha256,
        s._ingested_at                                                          AS _ingested_at,
        toUInt64(0)                                                             AS _source_version,
        s._loaded_at                                                            AS _loaded_at
    FROM {{ source('raw', 'ledger_postings') }} s
    WHERE s.event_type != 'PAYMENT_TENDER'
    {{ incremental_date_filter('s.effective_date') }}
    ORDER BY
        s.effective_date ASC,
        s.journal_id ASC,
        s.posting_id ASC,
        s._loaded_at DESC
    LIMIT 1 BY s.effective_date, s.journal_id, s.posting_id
),

tender_aggregated AS (
    SELECT
        min(s.posting_id)                                                       AS posting_id,
        s.journal_id                                                            AS journal_id,
        s.effective_date                                                        AS effective_date,
        argMax(s.idempotency_key, s._loaded_at)                                 AS idempotency_key,
        argMax(s.reference_id, s._loaded_at)                                    AS reference_id,
        'PAYMENT_TENDER'                                                        AS event_type,
        argMax(s.organization_code, s._loaded_at)                               AS organization_code,
        argMax(s.partner_code, s._loaded_at)                                    AS partner_code,
        argMax(s.status, s._loaded_at)                                          AS status,
        'TENDER_SPLIT'                                                          AS account_code,
        'Aggregated Payment Tender'                                             AS account_name,
        'ASSET'                                                                 AS account_type,
        'DEBIT'                                                                 AS normal_balance,
        'DEBIT'                                                                 AS direction,
        toDecimal64(sum(s.amount), 2)                                           AS amount,
        toDecimal64(sum(s.signed_amount), 2)                                    AS signed_amount,
        toDecimal64(sum(s.amount), 2)                                           AS tender_amount_idr,
        groupArray(s.account_code)                                              AS payment_method,
        argMax(s.origin, s._loaded_at)                                          AS origin,
        min(s.created_at)                                                       AS created_at,
        argMax(s._source_file, s._loaded_at)                                    AS _source_file,
        argMax(s._source_row, s._loaded_at)                                     AS _source_row,
        argMax(s._file_sha256, s._loaded_at)                                    AS _file_sha256,
        argMax(s._ingested_at, s._loaded_at)                                    AS _ingested_at,
        toUInt64(0)                                                             AS _source_version,
        max(s._loaded_at)                                                       AS _loaded_at
    FROM {{ source('raw', 'ledger_postings') }} s
    WHERE s.event_type = 'PAYMENT_TENDER'
    {{ incremental_date_filter('s.effective_date') }}
    GROUP BY
        s.effective_date,
        s.journal_id
)

SELECT * FROM regular_postings
UNION ALL
SELECT * FROM tender_aggregated

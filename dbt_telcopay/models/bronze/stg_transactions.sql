{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='tx_id',
        schema='raw',
        engine='ReplacingMergeTree(_source_version, is_deleted)',
        order_by='(tx_id)',
        indexes=[
            {'name': 'idx_stg_tx_id', 'definition': 'tx_id TYPE bloom_filter(0.01) GRANULARITY 1'}
        ],
        tags=['2_bronze_staging']
    )
}}

/*
  stg_transactions.sql - Source 1 (TelcoPay Core OLTP) Staging
  ============================================================
  Deduplicates raw.transactions deterministically on highest (record_revision, _loaded_at)
  per tx_id using external-sortable ORDER BY ... LIMIT 1 BY s.tx_id so 750k-1M+ daily loads
  stay within strict e2-medium ClickHouse memory bounds.
*/

SELECT
    s.tx_id                                                                 AS tx_id,
    if(s.transaction_id != '', s.transaction_id, s.tx_id)                   AS transaction_id,
    s.reference_number                                                      AS reference_number,
    s.transaction_timestamp                                                 AS transaction_timestamp,
    s.transaction_date                                                      AS transaction_date,
    trim(s.organization_code)                                               AS organization_code,
    trim(s.partner_id)                                                      AS partner_id,
    trim(s.partner_name)                                                    AS partner_name,
    trim(s.customer_id)                                                     AS customer_id,
    trim(s.customer_name)                                                   AS customer_name,
    trim(s.biller_code)                                                     AS biller_code,
    trim(s.msisdn)                                                          AS msisdn,
    trim(s.product_code)                                                    AS product_code,
    trim(s.product_name)                                                    AS product_name,
    trim(s.product_category)                                                AS product_category,
    toDecimal64(s.amount, 2)                                                AS amount,
    toDecimal64(s.customer_price, 2)                                        AS customer_price,
    toDecimal64(s.hpp, 2)                                                   AS hpp,
    toDecimal64(s.wholesale_cost_hpp, 2)                                    AS wholesale_cost_hpp,
    toDecimal64(s.mitra_fee, 2)                                             AS mitra_fee,
    s.status_code                                                           AS status_code,
    s.status                                                                AS status,
    s.source_sheet_status                                                   AS source_sheet_status,
    s.source_file_origin                                                    AS source_file_origin,
    s.voucher_code                                                          AS voucher_code,
    s.ledger_journal_id                                                     AS ledger_journal_id,
    if(s.source_system != '', s.source_system, 'SYNTHETIC')                 AS source_system,
    s._source_file                                                          AS _source_file,
    s._source_row                                                           AS _source_row,
    s._file_sha256                                                          AS _file_sha256,
    s._ingested_at                                                          AS _ingested_at,
    toUInt64(s.record_revision)                                             AS _source_version,
    s.record_revision                                                       AS record_revision,
    s.is_deleted                                                            AS is_deleted,
    s._loaded_at                                                            AS _loaded_at
FROM {{ source('raw', 'transactions') }} s
{{ incremental_where_clause('s.transaction_date') }}
ORDER BY
    s.tx_id ASC,
    s.record_revision DESC,
    s._loaded_at DESC
LIMIT 1 BY s.tx_id

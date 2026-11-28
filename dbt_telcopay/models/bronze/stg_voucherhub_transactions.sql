{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='tx_id',
        schema='raw',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(tx_id)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_voucherhub_transactions.sql - Source 5 (VoucherHub Secondary Reseller Server) Staging
  =========================================================================================
  Normalizes VoucherHub reseller CSV rows to the canonical TelcoPay transaction grain
  with organization_code = 'VOUCHERHUB' and deterministic external-sort deduplication on tx_id.
*/

SELECT
    s.tx_id                                                                 AS tx_id,
    s.tx_id                                                                 AS transaction_id,
    concat('REF-', s.tx_id)                                                 AS reference_number,
    s.transaction_timestamp                                                 AS transaction_timestamp,
    s.settlement_date                                                       AS transaction_date,
    'VOUCHERHUB'                                                            AS organization_code,
    trim(s.reseller_id)                                                     AS partner_id,
    trim(s.reseller_name)                                                   AS partner_name,
    trim(s.reseller_id)                                                     AS customer_id,
    trim(s.reseller_name)                                                   AS customer_name,
    trim(s.biller_code)                                                     AS biller_code,
    trim(s.msisdn)                                                          AS msisdn,
    trim(s.product_code)                                                    AS product_code,
    trim(s.product_name)                                                    AS product_name,
    trim(s.product_category)                                                AS product_category,
    toDecimal64(s.selling_price_idr, 2)                                     AS amount,
    toDecimal64(s.denom_idr, 2)                                             AS customer_price,
    toDecimal64(s.wholesale_cost_hpp, 2)                                    AS hpp,
    toDecimal64(s.wholesale_cost_hpp, 2)                                    AS wholesale_cost_hpp,
    toDecimal64(s.reseller_fee_idr, 2)                                      AS mitra_fee,
    '00'                                                                    AS status_code,
    s.status                                                                AS status,
    s.source_sheet_status                                                   AS source_sheet_status,
    'VOUCHERHUB_CSV'                                                        AS source_file_origin,
    s.voucher_serial                                                        AS voucher_code,
    ''                                                                      AS ledger_journal_id,
    s._source_file                                                          AS _source_file,
    s._source_row                                                           AS _source_row,
    s._file_sha256                                                          AS _file_sha256,
    s._ingested_at                                                          AS _ingested_at,
    toUInt64(s.record_revision)                                             AS _source_version,
    s.record_revision                                                       AS record_revision,
    s._loaded_at                                                            AS _loaded_at
FROM {{ source('raw', 'voucherhub_transactions') }} s
{{ incremental_where_clause('s.settlement_date') }}
ORDER BY
    s.tx_id ASC,
    s.record_revision DESC,
    s._loaded_at DESC
LIMIT 1 BY s.tx_id

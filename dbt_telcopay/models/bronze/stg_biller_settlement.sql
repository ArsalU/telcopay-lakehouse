{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='settlement_date',
        schema='raw',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(settlement_id, settlement_date)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_biller_settlement.sql - Source 3 (CoreTelco Carrier SFTP Settlement CSVs)
  =============================================================================
  Deduplicates raw.biller_settlement deterministically using key-ordered
  ORDER BY ... LIMIT 1 BY (external-sort bounded for 1M+ daily loads).
*/

SELECT
    s.settlement_id                                                         AS settlement_id,
    s.settlement_date                                                       AS settlement_date,
    trim(s.tx_id)                                                           AS tx_id,
    trim(s.biller_serial_number)                                            AS biller_serial_number,
    trim(s.msisdn)                                                          AS msisdn,
    trim(s.sku_code)                                                        AS sku_code,
    trim(s.biller_status)                                                   AS biller_status,
    toDecimal64(s.wholesale_deducted_idr, 2)                                AS wholesale_deducted_idr,
    s.biller_timestamp                                                      AS biller_timestamp,
    s._source_file                                                          AS _source_file,
    s._source_row                                                           AS _source_row,
    s._file_sha256                                                          AS _file_sha256,
    s._ingested_at                                                          AS _ingested_at,
    toUInt64(0)                                                             AS _source_version,
    s._loaded_at                                                            AS _loaded_at
FROM {{ source('raw', 'biller_settlement') }} s
{{ incremental_where_clause('s.settlement_date') }}
ORDER BY
    s.settlement_id ASC,
    s.settlement_date ASC,
    s._loaded_at DESC
LIMIT 1 BY s.settlement_date, s.settlement_id

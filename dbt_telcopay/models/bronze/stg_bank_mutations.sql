{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='mutation_id',
        schema='raw',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(settlement_date, bank_code, mutation_id)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_bank_mutations.sql - Source 4 (BNV Indonesian & FCSB English MCM Statements)
  ================================================================================
  Normalizes dual-bank CSV statements into a single canonical mutation stream:
    - bank_code IN ('BNV', 'FCSB')
    - direction IN ('CR', 'DB')
    - mutation_category IN ('PARTNER_TOPUP', 'BILLER_REPLENISH', 'FEE')
*/

SELECT
    s.mutation_id                                                           AS mutation_id,
    s.settlement_date                                                       AS settlement_date,
    upper(trim(s.bank_code))                                                AS bank_code,
    argMax(trim(s.account_no), s._loaded_at)                                AS account_no,
    argMax(trim(s.reference_no), s._loaded_at)                              AS reference_no,
    argMax(trim(s.description), s._loaded_at)                               AS description,
    argMax(upper(trim(s.direction)), s._loaded_at)                          AS direction,
    argMax(upper(trim(s.mutation_category)), s._loaded_at)                  AS mutation_category,
    argMax(trim(s.counterparty_code), s._loaded_at)                         AS counterparty_code,
    argMax(s.raw_amount_str, s._loaded_at)                                  AS raw_amount_str,
    toDecimal64(argMax(s.amount_idr, s._loaded_at), 2)                      AS amount_idr,
    toDecimal64(argMax(s.running_balance_idr, s._loaded_at), 2)             AS running_balance_idr,
    argMax(s._source_file, s._loaded_at)                                    AS _source_file,
    argMax(s._source_row, s._loaded_at)                                     AS _source_row,
    argMax(s._file_sha256, s._loaded_at)                                    AS _file_sha256,
    argMax(s._ingested_at, s._loaded_at)                                    AS _ingested_at,
    toUInt64(0)                                                             AS _source_version,
    max(s._loaded_at)                                                       AS _loaded_at
FROM {{ source('raw', 'bank_mutations') }} s
WHERE upper(trim(s.bank_code)) IN ('BNV', 'FCSB')
{{ incremental_date_filter('s.settlement_date') }}
GROUP BY
    s.settlement_date,
    upper(trim(s.bank_code)),
    s.mutation_id

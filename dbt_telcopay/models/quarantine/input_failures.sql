{{
    config(
        materialized='view',
        schema='quarantine',
        tags=['4_quarantine_dlq']
    )
}}

/*
  input_failures.sql - Gate 1 Multi-Error Structural Schema Quarantine (DLQ)
  ==========================================================================
  Uses ClickHouse higher-order functions (arrayFilter) to capture all structural
  schema violations in a single pass across Bronze transaction streams:
    - tx_id = ''
    - amount <= 0
    - customer_price <= 0
    - product_code = ''
    - organization_code = ''
*/

WITH raw_unioned AS (
    SELECT
        tx_id,
        transaction_id,
        transaction_timestamp,
        transaction_date,
        organization_code,
        partner_id,
        partner_name,
        customer_name,
        product_code,
        product_name,
        amount,
        customer_price,
        wholesale_cost_hpp,
        source_sheet_status,
        source_file_origin
    FROM {{ ref('stg_transactions') }}

    UNION ALL

    SELECT
        tx_id,
        transaction_id,
        transaction_timestamp,
        transaction_date,
        organization_code,
        partner_id,
        partner_name,
        customer_name,
        product_code,
        product_name,
        amount,
        customer_price,
        wholesale_cost_hpp,
        source_sheet_status,
        source_file_origin
    FROM {{ ref('stg_voucherhub_transactions') }}
),

evaluated AS (
    SELECT
        *,
        arrayFilter(x -> x != '', [
            if(trim(tx_id) = '' OR isNull(tx_id), 'MISSING_TX_ID', ''),
            if(isNull(amount), 'NULL_AMOUNT', if(amount <= 0, 'NON_POSITIVE_AMOUNT', '')),
            if(isNull(customer_price), 'NULL_CUSTOMER_PRICE', if(customer_price <= 0, 'NON_POSITIVE_CUSTOMER_PRICE', '')),
            if(isNull(transaction_date) OR transaction_date <= toDate('1970-01-01'), 'MALFORMED_TRANSACTION_DATE', ''),
            if(trim(product_code) = '' OR isNull(product_code), 'MISSING_PRODUCT_CODE', ''),
            if(trim(organization_code) = '' OR isNull(organization_code), 'MISSING_ORGANIZATION_CODE', ''),
            if(source_sheet_status != 'SUCCESS', 'SOURCE_SHEET_STATUS_FAILED', '')
        ]) AS failure_reasons
    FROM raw_unioned
)

SELECT
    tx_id,
    transaction_id,
    transaction_timestamp,
    transaction_date,
    organization_code,
    partner_id,
    partner_name,
    customer_name,
    product_code,
    product_name,
    amount,
    customer_price,
    wholesale_cost_hpp,
    source_sheet_status,
    source_file_origin,
    failure_reasons,
    length(failure_reasons)                                                 AS failure_count,
    now()                                                                   AS quarantined_at
FROM evaluated
WHERE length(failure_reasons) > 0

UNION ALL

SELECT
    c.tx_id                                                                 AS tx_id,
    c.transaction_id                                                        AS transaction_id,
    c.transaction_timestamp                                                 AS transaction_timestamp,
    c.transaction_date                                                      AS transaction_date,
    c.organization_code                                                     AS organization_code,
    c.partner_id                                                            AS partner_id,
    c.partner_name                                                          AS partner_name,
    c.customer_name                                                         AS customer_name,
    c.product_code                                                          AS product_code,
    c.product_name                                                          AS product_name,
    toDecimal64(c.amount, 2)                                                AS amount,
    toDecimal64(c.customer_price, 2)                                        AS customer_price,
    toDecimal64(c.wholesale_cost_hpp, 2)                                    AS wholesale_cost_hpp,
    c.source_sheet_status                                                   AS source_sheet_status,
    c.source_file_origin                                                    AS source_file_origin,
    c.failure_reasons                                                       AS failure_reasons,
    toUInt64(c.failure_count)                                               AS failure_count,
    c.quarantined_at                                                        AS quarantined_at
FROM {{ source('raw', 'contract_quarantine_failures') }} c

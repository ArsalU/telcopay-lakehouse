{{
    config(
        materialized='table',
        schema='raw',
        engine='MergeTree()',
        order_by='(entity_type, entity_code, effective_from)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_master_data.sql - Source 2 SCD Type 2 Temporal Master Data Staging
  ======================================================================
  Stages SCD2 history from:
    1. raw.master_products (versioned SKU wholesale HPP & selling prices)
    2. raw.master_partner_contracts (versioned partner tier & custom rebate contracts)
    3. raw.master_partners (canonical B2B partner & VoucherHub reseller directory)

  Implements the 1970-01-01 Epoch Bootstrap Guard:
    Version 1 of every master SKU and partner contract has
    effective_from = toDateTime('1970-01-01 00:00:00') so backdated or early-window
    transactions never fail Point-in-Time ASOF LEFT JOINs.
*/

WITH products_scd2 AS (
    SELECT
        'PRODUCT'                                                           AS entity_type,
        upper(trim(s.sku_code))                                             AS entity_code,
        argMax(s.product_name, s._loaded_at)                                AS entity_name,
        argMax(s.category, s._loaded_at)                                    AS product_category,
        toDecimal64(argMax(s.denom_idr, s._loaded_at), 2)                   AS denom_idr,
        toDecimal64(argMax(s.hpp_biller, s._loaded_at), 2)                  AS hpp_biller,
        toDecimal64(argMax(s.harga_jual, s._loaded_at), 2)                  AS harga_jual,
        argMax(s.biller_code, s._loaded_at)                                 AS biller_code,
        'TELCOPAY'                                                          AS organization_code,
        ''                                                                  AS partner_tier,
        ''                                                                  AS business_line,
        ''                                                                  AS tax_treatment,
        toDecimal64(0, 4)                                                   AS custom_rebate_pct,
        toDecimal64(0, 2)                                                   AS discount_idr,
        ''                                                                  AS region,
        s.version_num                                                       AS version_num,
        argMax(s.is_current, s._loaded_at)                                  AS is_current,
        if(
            s.version_num = 1,
            toDateTime('1970-01-01 00:00:00'),
            argMax(s.valid_from, s._loaded_at)
        )                                                                   AS effective_from,
        coalesce(
            argMax(s.valid_to, s._loaded_at),
            toDateTime('2099-12-31 23:59:59')
        )                                                                   AS effective_to,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM {{ source('raw', 'master_products') }} s
    GROUP BY
        upper(trim(s.sku_code)),
        s.version_num
),

contracts_scd2 AS (
    SELECT
        'PARTNER_CONTRACT'                                                  AS entity_type,
        upper(trim(s.partner_code))                                         AS entity_code,
        argMax(s.partner_name, s._loaded_at)                                AS entity_name,
        ''                                                                  AS product_category,
        toDecimal64(0, 2)                                                   AS denom_idr,
        toDecimal64(0, 2)                                                   AS hpp_biller,
        toDecimal64(0, 2)                                                   AS harga_jual,
        ''                                                                  AS biller_code,
        argMax(s.organization_code, s._loaded_at)                           AS organization_code,
        argMax(s.partner_tier, s._loaded_at)                                AS partner_tier,
        argMax(s.business_line, s._loaded_at)                               AS business_line,
        argMax(s.tax_treatment, s._loaded_at)                               AS tax_treatment,
        toDecimal64(argMax(s.custom_rebate_pct, s._loaded_at), 4)           AS custom_rebate_pct,
        toDecimal64(0, 2)                                                   AS discount_idr,
        ''                                                                  AS region,
        s.version_num                                                       AS version_num,
        argMax(s.is_current, s._loaded_at)                                  AS is_current,
        if(
            s.version_num = 1,
            toDateTime('1970-01-01 00:00:00'),
            argMax(s.valid_from, s._loaded_at)
        )                                                                   AS effective_from,
        coalesce(
            argMax(s.valid_to, s._loaded_at),
            toDateTime('2099-12-31 23:59:59')
        )                                                                   AS effective_to,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM raw.master_partner_contracts s
    GROUP BY
        upper(trim(s.partner_code)),
        s.version_num
),

partners_directory AS (
    SELECT
        'PARTNER'                                                           AS entity_type,
        upper(trim(s.partner_code))                                         AS entity_code,
        argMax(s.partner_name, s._loaded_at)                                AS entity_name,
        argMax(s.business_archetype, s._loaded_at)                          AS product_category,
        toDecimal64(0, 2)                                                   AS denom_idr,
        toDecimal64(0, 2)                                                   AS hpp_biller,
        toDecimal64(0, 2)                                                   AS harga_jual,
        argMax(s.settlement_bank_code, s._loaded_at)                        AS biller_code,
        argMax(s.organization_code, s._loaded_at)                           AS organization_code,
        argMax(s.assigned_tier, s._loaded_at)                               AS partner_tier,
        argMax(s.business_line, s._loaded_at)                               AS business_line,
        argMax(s.tax_treatment, s._loaded_at)                               AS tax_treatment,
        toDecimal64(argMax(s.rebate_pct, s._loaded_at), 4)                  AS custom_rebate_pct,
        toDecimal64(argMax(s.discount_idr, s._loaded_at), 2)                AS discount_idr,
        argMax(s.region, s._loaded_at)                                      AS region,
        toInt32(1)                                                          AS version_num,
        toUInt8(1)                                                          AS is_current,
        toDateTime('1970-01-01 00:00:00')                                   AS effective_from,
        toDateTime('2099-12-31 23:59:59')                                   AS effective_to,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM raw.master_partners s
    GROUP BY
        upper(trim(s.partner_code))
)

SELECT * FROM products_scd2
UNION ALL
SELECT * FROM contracts_scd2
UNION ALL
SELECT * FROM partners_directory

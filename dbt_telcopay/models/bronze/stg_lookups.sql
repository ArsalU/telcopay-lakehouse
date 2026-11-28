{{
    config(
        materialized='table',
        schema='raw',
        engine='MergeTree()',
        order_by='(lookup_type, lookup_key)',
        tags=['2_bronze_staging']
    )
}}

/*
  stg_lookups.sql - Bronze Parquet Lookup Staging (Catalog Products & Partner Tiers)
  ==================================================================================
  Uses deterministic argMax(..., s._loaded_at) per Guardrail 3 (never anyLast()).
*/

WITH catalog_dedup AS (
    SELECT
        'PRODUCT'                                                           AS lookup_type,
        upper(trim(s.product_code))                                         AS lookup_key,
        argMax(s.product_name, s._loaded_at)                                AS display_name,
        argMax(s.product_type, s._loaded_at)                                AS category_or_tier,
        'TELCOPAY'                                                          AS organization_code,
        argMax(s.biller_code, s._loaded_at)                                 AS biller_or_bank_code,
        ''                                                                  AS business_line,
        ''                                                                  AS tax_treatment,
        ''                                                                  AS region,
        toDecimal64(argMax(s.denom_idr, s._loaded_at), 2)                   AS denom_idr,
        toDecimal64(argMax(s.hpp_biller, s._loaded_at), 2)                  AS hpp_biller,
        toDecimal64(argMax(s.harga_jual, s._loaded_at), 2)                  AS harga_jual,
        toDecimal64(0, 4)                                                   AS rebate_pct,
        toDecimal64(0, 2)                                                   AS discount_idr,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM {{ source('raw', 'catalog_products') }} s
    GROUP BY upper(trim(s.product_code))
),

partner_dedup AS (
    SELECT
        'PARTNER'                                                           AS lookup_type,
        upper(trim(s.partner_code))                                         AS lookup_key,
        argMax(s.partner_name, s._loaded_at)                                AS display_name,
        argMax(s.partner_tier, s._loaded_at)                                AS category_or_tier,
        argMax(s.organization_code, s._loaded_at)                           AS organization_code,
        argMax(s.settlement_bank_code, s._loaded_at)                        AS biller_or_bank_code,
        argMax(s.business_line, s._loaded_at)                               AS business_line,
        argMax(s.tax_treatment, s._loaded_at)                               AS tax_treatment,
        argMax(s.region, s._loaded_at)                                      AS region,
        toDecimal64(0, 2)                                                   AS denom_idr,
        toDecimal64(0, 2)                                                   AS hpp_biller,
        toDecimal64(0, 2)                                                   AS harga_jual,
        toDecimal64(argMax(s.rebate_pct, s._loaded_at), 4)                  AS rebate_pct,
        toDecimal64(argMax(s.discount_idr, s._loaded_at), 2)                AS discount_idr,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM raw.partner_tiers s
    GROUP BY upper(trim(s.partner_code))
)

SELECT * FROM catalog_dedup
UNION ALL
SELECT * FROM partner_dedup

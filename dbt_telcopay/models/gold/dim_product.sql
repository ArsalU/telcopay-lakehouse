{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='(product_code, effective_from)',
        tags=['5_gold_marts']
    )
}}

/*
  dim_product.sql - Conformed Gold Product SCD2 Dimension
  =======================================================
  Emits one row per SCD2 version (entity_id, effective_from, effective_to, is_current)
  with surrogate key cityHash64(concat(entity_id, ':', toString(effective_from)))
  per Phase 2.2.
*/

SELECT
    cityHash64(concat(s.entity_code, ':', toString(s.effective_from)))      AS product_key,
    s.entity_code                                                           AS product_code,
    s.entity_name                                                           AS product_name,
    s.product_category                                                      AS product_category,
    toDecimal64(s.denom_idr, 2)                                             AS denom_idr,
    toDecimal64(s.hpp_biller, 2)                                            AS current_hpp_idr,
    toDecimal64(s.harga_jual, 2)                                            AS current_sell_price_idr,
    s.biller_code                                                           AS biller_code,
    s.version_num                                                           AS version_num,
    s.effective_from                                                        AS effective_from,
    s.effective_to                                                          AS effective_to,
    s.is_current                                                            AS is_current,
    s._loaded_at                                                            AS updated_at
FROM {{ ref('stg_master_data') }} s
WHERE s.entity_type = 'PRODUCT'

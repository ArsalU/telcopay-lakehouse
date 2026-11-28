{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='(organization_code, partner_id, effective_from)',
        tags=['5_gold_marts']
    )
}}

/*
  dim_organization.sql - Conformed Multi-Tenant Partner & Organization SCD2 Dimension
  ===================================================================================
  Emits one row per SCD2 contract/partner version with
  surrogate key cityHash64(concat(organization_code, ':', partner_id, ':', toString(effective_from)))
  per Phase 2.2.
*/

WITH base_partners AS (
    SELECT
        s.entity_code                                                       AS partner_id,
        argMax(s.entity_name, s._loaded_at)                                 AS partner_name,
        argMax(s.organization_code, s._loaded_at)                           AS organization_code,
        argMax(s.partner_tier, s._loaded_at)                                AS base_partner_tier,
        argMax(s.business_line, s._loaded_at)                               AS business_line,
        argMax(s.tax_treatment, s._loaded_at)                               AS tax_treatment,
        argMax(s.biller_code, s._loaded_at)                                 AS settlement_bank_code,
        argMax(s.region, s._loaded_at)                                      AS region,
        toDecimal64(argMax(s.custom_rebate_pct, s._loaded_at), 4)           AS rebate_pct,
        toDecimal64(argMax(s.discount_idr, s._loaded_at), 2)                AS discount_idr,
        max(s._loaded_at)                                                   AS _loaded_at
    FROM {{ ref('stg_master_data') }} s
    WHERE s.entity_type = 'PARTNER'
    GROUP BY s.entity_code
),

contracts_versions AS (
    SELECT
        s.entity_code                                                       AS partner_id,
        s.partner_tier                                                      AS contract_partner_tier,
        toDecimal64(s.custom_rebate_pct, 4)                                 AS contract_rebate_pct,
        s.version_num                                                       AS contract_version_num,
        s.effective_from                                                    AS effective_from,
        s.effective_to                                                      AS effective_to,
        s.is_current                                                        AS is_current,
        s._loaded_at                                                        AS _loaded_at
    FROM {{ ref('stg_master_data') }} s
    WHERE s.entity_type = 'PARTNER_CONTRACT'
)

SELECT
    cityHash64(concat(p.organization_code, ':', p.partner_id, ':', toString(c.effective_from))) AS organization_key,
    p.partner_id                                                            AS partner_id,
    p.partner_name                                                          AS partner_name,
    c.contract_partner_tier                                                 AS partner_tier,
    p.organization_code                                                     AS organization_code,
    p.business_line                                                         AS business_line,
    p.tax_treatment                                                         AS tax_treatment,
    p.settlement_bank_code                                                  AS settlement_bank_code,
    p.region                                                                AS region,
    c.contract_rebate_pct                                                   AS rebate_pct,
    p.discount_idr                                                          AS discount_idr,
    c.contract_version_num                                                  AS contract_version_num,
    c.effective_from                                                        AS effective_from,
    c.effective_to                                                          AS effective_to,
    c.is_current                                                            AS is_current,
    greatest(p._loaded_at, c._loaded_at)                                    AS updated_at
FROM base_partners p
INNER JOIN contracts_versions c ON p.partner_id = c.partner_id

UNION ALL

SELECT
    cityHash64(concat(p.organization_code, ':', p.partner_id, ':', toString(toDateTime('1970-01-01 00:00:00')))) AS organization_key,
    p.partner_id                                                            AS partner_id,
    p.partner_name                                                          AS partner_name,
    p.base_partner_tier                                                     AS partner_tier,
    p.organization_code                                                     AS organization_code,
    p.business_line                                                         AS business_line,
    p.tax_treatment                                                         AS tax_treatment,
    p.settlement_bank_code                                                  AS settlement_bank_code,
    p.region                                                                AS region,
    p.rebate_pct                                                            AS rebate_pct,
    p.discount_idr                                                          AS discount_idr,
    toInt32(1)                                                              AS contract_version_num,
    toDateTime('1970-01-01 00:00:00')                                       AS effective_from,
    toDateTime('2099-12-31 23:59:59')                                       AS effective_to,
    toUInt8(1)                                                              AS is_current,
    p._loaded_at                                                            AS updated_at
FROM base_partners p
WHERE p.partner_id NOT IN (SELECT DISTINCT partner_id FROM contracts_versions)

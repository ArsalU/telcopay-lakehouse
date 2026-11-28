-- depends_on: {{ ref('pattern_rules') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='tx_id',
        schema='silver',
        engine='ReplacingMergeTree(_loaded_at)',
        order_by='(tx_id)',
        tags=['3_silver_cleansing']
    )
}}

/*
  int_transactions_enriched.sql - Silver Point-in-Time SCD2 & 6-Level Waterfall Enrichment
  =========================================================================================
  1. Unions Source 1 (`stg_transactions` -> `TELCOPAY`) and Source 5 (`stg_voucherhub_transactions` -> `VOUCHERHUB`).
  2. Executes ClickHouse Point-in-Time Temporal Joins against `stg_master_data`
     (`PRODUCT` and `PARTNER_CONTRACT`) using `effective_from <= tx.transaction_timestamp AND tx.transaction_timestamp < effective_to`
     with the `1970-01-01` Epoch Bootstrap Guard on Version 1 records.
  3. Resolves partner pricing tiers via the 6-Level Hierarchical Waterfall:
       Level 1: Exact SCD2 Contract Match (`PARTNER_CONTRACT`)
       Level 2: Exact Partner Tier Lookup (`stg_lookups` `PARTNER`)
       Level 3: Dynamic Pattern Rules (`generate_pattern_rules` macro over `pattern_rules.csv`)
       Level 4: Organization Default (`organization_code = 'VOUCHERHUB'` -> `'BUCKET_SERVER_TIER_1'`)
       Level 5: Carrier Direct Override (`positionCaseInsensitive(product_name, 'CELLWAVE') > 0` -> `'BUCKET_TELCO_DIRECT'`)
       Level 6: Fallback Quarantine (`'UNMAPPED_PARTNER'`)
*/

WITH unioned_tx AS (
    {{ select_source_transactions(ref('stg_transactions'), 'source_system', 'is_deleted') }}

    UNION ALL

    {{ select_source_transactions(ref('stg_voucherhub_transactions'), "'SYNTHETIC'", 'toUInt8(0)') }}
),

m_prod AS (
    SELECT
        entity_code AS sku_code,
        entity_name AS master_product_name,
        product_category AS master_product_category,
        denom_idr AS master_denom_idr,
        hpp_biller AS master_hpp_biller,
        harga_jual AS master_harga_jual,
        biller_code AS master_biller_code,
        version_num AS product_version_num,
        effective_from,
        effective_to
    FROM {{ ref('stg_master_data') }}
    WHERE entity_type = 'PRODUCT'
),

m_ctr AS (
    SELECT
        entity_code AS partner_code,
        entity_name AS contract_partner_name,
        partner_tier AS contract_partner_tier,
        business_line AS contract_business_line,
        tax_treatment AS contract_tax_treatment,
        custom_rebate_pct AS contract_rebate_pct,
        version_num AS contract_version_num,
        effective_from,
        effective_to
    FROM {{ ref('stg_master_data') }}
    WHERE entity_type = 'PARTNER_CONTRACT'
),

l_prod AS (
    SELECT
        lookup_key AS product_code,
        display_name AS lookup_product_name,
        category_or_tier AS lookup_product_category,
        biller_or_bank_code AS lookup_biller_code,
        denom_idr AS lookup_denom_idr,
        hpp_biller AS lookup_hpp_biller,
        harga_jual AS lookup_harga_jual
    FROM {{ ref('stg_lookups') }}
    WHERE lookup_type = 'PRODUCT'
),

l_ptr AS (
    SELECT
        lookup_key AS partner_code,
        display_name AS lookup_partner_name,
        category_or_tier AS lookup_partner_tier,
        business_line AS lookup_business_line,
        tax_treatment AS lookup_tax_treatment,
        region AS lookup_region,
        rebate_pct AS lookup_rebate_pct,
        discount_idr AS lookup_discount_idr
    FROM {{ ref('stg_lookups') }}
    WHERE lookup_type = 'PARTNER'
),

asof_joined AS (
    SELECT
        tx.tx_id                                                            AS tx_id,
        tx.transaction_id                                                   AS transaction_id,
        tx.reference_number                                                 AS reference_number,
        tx.transaction_timestamp                                            AS transaction_timestamp,
        tx.transaction_date                                                 AS transaction_date,
        tx.organization_code                                                AS organization_code,
        tx.partner_id                                                       AS partner_id,
        tx.partner_name                                                     AS partner_name,
        tx.customer_id                                                      AS customer_id,
        tx.customer_name                                                    AS customer_name,
        tx.msisdn                                                           AS msisdn,
        tx.product_code                                                     AS product_code,
        tx.product_name                                                     AS raw_product_name,
        tx.product_category                                                 AS raw_product_category,
        tx.amount                                                           AS amount,
        tx.customer_price                                                   AS customer_price,
        tx.hpp                                                              AS raw_hpp,
        tx.wholesale_cost_hpp                                               AS raw_wholesale_cost_hpp,
        tx.mitra_fee                                                        AS mitra_fee,
        tx.status_code                                                      AS status_code,
        tx.status                                                           AS status,
        tx.source_sheet_status                                              AS source_sheet_status,
        tx.source_file_origin                                               AS source_file_origin,
        tx.voucher_code                                                     AS voucher_code,
        tx.ledger_journal_id                                                AS ledger_journal_id,
        tx.source_system                                                    AS source_system,
        tx.is_deleted                                                       AS is_deleted,
        tx._source_file                                                     AS _source_file,
        tx._source_row                                                      AS _source_row,
        tx._file_sha256                                                     AS _file_sha256,
        tx._ingested_at                                                     AS _ingested_at,
        tx._source_version                                                  AS _source_version,
        tx._loaded_at                                                       AS _loaded_at,

        -- Point-in-Time Product Resolution (guarded by [effective_from, effective_to))
        multiIf(
            m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
            m_prod.sku_code,
            l_prod.product_code != '',
            l_prod.product_code,
            'UNMAPPED_PRODUCT'
        )                                                                   AS resolved_product_code,

        multiIf(
            m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
            m_prod.master_product_name,
            l_prod.product_code != '',
            l_prod.lookup_product_name,
            tx.product_name
        )                                                                   AS product_name,

        multiIf(
            m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
            m_prod.master_product_category,
            l_prod.product_code != '',
            l_prod.lookup_product_category,
            tx.product_category
        )                                                                   AS product_category,

        multiIf(
            m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
            m_prod.master_biller_code,
            l_prod.product_code != '',
            l_prod.lookup_biller_code,
            tx.biller_code != '',
            tx.biller_code,
            'BILLER_CORETELCO'
        )                                                                   AS biller_code,

        toDecimal64(
            multiIf(
                m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
                m_prod.master_hpp_biller,
                l_prod.product_code != '',
                l_prod.lookup_hpp_biller,
                tx.wholesale_cost_hpp
            ),
            2
        )                                                                   AS resolved_hpp_idr,

        toDecimal64(
            multiIf(
                m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
                m_prod.master_harga_jual,
                l_prod.product_code != '',
                l_prod.lookup_harga_jual,
                tx.amount
            ),
            2
        )                                                                   AS resolved_sell_price_idr,

        if(
            m_prod.sku_code != '' AND tx.transaction_timestamp < m_prod.effective_to,
            m_prod.product_version_num,
            toInt32(0)
        )                                                                   AS product_version_num,

        if(
            m_ctr.partner_code != '' AND tx.transaction_timestamp < m_ctr.effective_to,
            m_ctr.contract_version_num,
            toInt32(0)
        )                                                                   AS contract_version_num,

        -- 6-Level Hierarchical Waterfall Tier Resolution
        multiIf(
            -- Level 1: Exact SCD2 Contract Match
            m_ctr.contract_partner_tier != '' AND tx.transaction_timestamp < m_ctr.effective_to,
            m_ctr.contract_partner_tier,

            -- Level 2: Exact Partner Tier Lookup
            l_ptr.lookup_partner_tier != '',
            l_ptr.lookup_partner_tier,

            -- Level 3: Dynamic Pattern Rules (compiled from pattern_rules.csv)
            {{ generate_pattern_rules('tx.partner_name') }}

            -- Level 4: Organization Default (VoucherHub Resellers)
            tx.organization_code = 'VOUCHERHUB',
            'BUCKET_SERVER_TIER_1',

            -- Level 5: Carrier Direct Override (CellWave Direct Carrier)
            positionCaseInsensitive(tx.product_name, 'CELLWAVE') > 0,
            'BUCKET_TELCO_DIRECT',

            -- Level 6: Fallback Quarantine
            'UNMAPPED_PARTNER'
        )                                                                   AS resolved_tier,

        multiIf(
            m_ctr.contract_partner_tier != '' AND tx.transaction_timestamp < m_ctr.effective_to,
            'L1_SCD2_CONTRACT',
            l_ptr.lookup_partner_tier != '',
            'L2_PARTNER_LOOKUP',
            positionCaseInsensitive(tx.partner_name, 'SHOPAGORA') > 0
                OR positionCaseInsensitive(tx.partner_name, 'POCKETPAY') > 0
                OR positionCaseInsensitive(tx.partner_name, 'QUICKSWITCH') > 0
                OR positionCaseInsensitive(tx.partner_name, 'SKYBOOK') > 0
                OR positionCaseInsensitive(tx.partner_name, 'MINIMART') > 0
                OR positionCaseInsensitive(tx.partner_name, 'SWITCHNET') > 0
                OR positionCaseInsensitive(tx.partner_name, 'KOPERASI MITRA') > 0
                OR positionCaseInsensitive(tx.partner_name, 'VOUCHERKIOSK') > 0
                OR positionCaseInsensitive(tx.partner_name, 'VOUCHERKOSK') > 0,
            'L3_PATTERN_RULE',
            tx.organization_code = 'VOUCHERHUB',
            'L4_ORG_DEFAULT',
            positionCaseInsensitive(tx.product_name, 'CELLWAVE') > 0,
            'L5_CARRIER_OVERRIDE',
            'L6_UNMAPPED_PARTNER'
        )                                                                   AS tier_resolution_level,

        multiIf(
            m_ctr.contract_business_line != '' AND tx.transaction_timestamp < m_ctr.effective_to,
            m_ctr.contract_business_line,
            l_ptr.lookup_business_line != '',
            l_ptr.lookup_business_line,
            positionCaseInsensitive(tx.partner_name, 'SWITCHNET') > 0,
            'SWITCHING',
            tx.organization_code = 'VOUCHERHUB',
            'SERVER_RESELLER',
            positionCaseInsensitive(tx.product_name, 'CELLWAVE') > 0,
            'PPOB',
            'B2B_AGGREGATOR'
        )                                                                   AS business_line,

        multiIf(
            m_ctr.contract_tax_treatment != '' AND tx.transaction_timestamp < m_ctr.effective_to,
            m_ctr.contract_tax_treatment,
            l_ptr.lookup_tax_treatment != '',
            l_ptr.lookup_tax_treatment,
            'PPN_11'
        )                                                                   AS tax_treatment,

        if(l_ptr.lookup_region != '', l_ptr.lookup_region, 'Nasional')      AS region,

        toDecimal64(
            multiIf(
                m_ctr.partner_code != '' AND tx.transaction_timestamp < m_ctr.effective_to,
                m_ctr.contract_rebate_pct,
                l_ptr.partner_code != '',
                l_ptr.lookup_rebate_pct,
                0
            ),
            4
        )                                                                   AS resolved_rebate_pct

    FROM unioned_tx tx
    LEFT JOIN m_prod
        ON upper(trim(tx.product_code)) = m_prod.sku_code
       AND tx.transaction_timestamp >= m_prod.effective_from
       AND tx.transaction_timestamp < m_prod.effective_to
    LEFT JOIN m_ctr
        ON upper(trim(tx.partner_id)) = m_ctr.partner_code
       AND tx.transaction_timestamp >= m_ctr.effective_from
       AND tx.transaction_timestamp < m_ctr.effective_to
    LEFT JOIN l_prod
        ON upper(trim(tx.product_code)) = l_prod.product_code
    LEFT JOIN l_ptr
        ON upper(trim(tx.partner_id)) = l_ptr.partner_code
)

SELECT
    * EXCEPT (is_deleted),
    toDecimal64(if(status = 'REVERSED', 0, amount), 2)                      AS gross_revenue_idr,
    toDecimal64(if(status = 'REVERSED', 0, raw_wholesale_cost_hpp), 2)     AS wholesale_cost_hpp,
    toDecimal64(if(status = 'REVERSED', 0, amount - raw_wholesale_cost_hpp), 2) AS net_margin_idr,
    multiIf(
        coalesce(is_deleted, 0) = 1,
        'RETRACTED',
        resolved_product_code = 'UNMAPPED_PRODUCT',
        'UNMAPPED_PRODUCT',
        resolved_tier = 'UNMAPPED_PARTNER',
        'UNMAPPED_PARTNER',
        'ENRICHED'
    )                                                                       AS enrichment_status
FROM asof_joined

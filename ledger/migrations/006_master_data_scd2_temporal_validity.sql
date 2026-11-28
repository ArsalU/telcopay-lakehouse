-- =============================================================================
-- TelcoPay Lakehouse - Migration 006: SCD Type 2 Temporal Validity Schema
-- Adds valid_from, valid_to, is_current, version_num to master_products and
-- master_partner_contracts, and seeds multi-version history for ASOF LEFT JOIN.
-- =============================================================================

-- 1. Upgrade master_products for multi-version SCD Type 2 history
ALTER TABLE public.master_products
    DROP CONSTRAINT IF EXISTS uq_master_products_sku_v1;

ALTER TABLE public.master_products
    ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01 00:00:00+00',
    ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS version_num INT NOT NULL DEFAULT 1;

CREATE UNIQUE INDEX IF NOT EXISTS uq_master_products_sku_version
    ON public.master_products(sku_code, version_num);

-- Ensure TP-DATA-10GB has Version 1 (pre-2026-06-02) and Version 2 (from 2026-06-02 onward)
-- so ClickHouse ASOF LEFT JOIN + 1970-01-01 Epoch Bootstrap Guard can be verified.
UPDATE public.master_products
SET hpp_biller = 68000.00,
    harga_jual = 73000.00,
    valid_from = '1970-01-01 00:00:00+00',
    valid_to = '2026-06-02 00:00:00+00',
    is_current = FALSE,
    version_num = 1
WHERE sku_code = 'TP-DATA-10GB' AND version_num = 1;

INSERT INTO public.master_products (
    sku_code, product_name, category, denom_idr,
    hpp_biller, harga_jual, biller_code,
    valid_from, valid_to, is_current, version_num
)
VALUES (
    'TP-DATA-10GB', 'CoreTelco Data 10GB 30D', 'DATA', 75000.00,
    69000.00, 74000.00, 'BILLER_CORETELCO',
    '2026-06-02 00:00:00+00', NULL, TRUE, 2
)
ON CONFLICT (sku_code, version_num) DO UPDATE SET
    hpp_biller = EXCLUDED.hpp_biller,
    harga_jual = EXCLUDED.harga_jual,
    valid_from = EXCLUDED.valid_from,
    valid_to = EXCLUDED.valid_to,
    is_current = EXCLUDED.is_current;

-- 2. Upgrade master_partner_contracts for multi-version SCD Type 2 history
ALTER TABLE public.master_partner_contracts
    ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01 00:00:00+00',
    ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS version_num INT NOT NULL DEFAULT 1;

CREATE UNIQUE INDEX IF NOT EXISTS uq_master_partner_contracts_version
    ON public.master_partner_contracts(partner_code, version_num);

-- Seed baseline Version 1 contracts for all partners, with ShopAgora Marketplace (PTR_ECOMM_01)
-- migrating from BUCKET_STANDARD (v1: 1970-01-01 -> 2026-06-02) to BUCKET_ECOMMERCE (v2: 2026-06-02 -> NULL)
INSERT INTO public.master_partner_contracts (
    contract_id, partner_code, partner_tier, custom_rebate_pct,
    valid_from, valid_to, is_current, version_num
)
VALUES
    ('CTR-ECOMM-01-V1', 'PTR_ECOMM_01', 'BUCKET_STANDARD', 0.0050, '1970-01-01 00:00:00+00', '2026-06-02 00:00:00+00', FALSE, 1),
    ('CTR-ECOMM-01-V2', 'PTR_ECOMM_01', 'BUCKET_ECOMMERCE', 0.0150, '2026-06-02 00:00:00+00', NULL, TRUE, 2),
    ('CTR-WALLET-02-V1', 'PTR_WALLET_02', 'BUCKET_EWALLET', 0.0140, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-REMIT-03-V1', 'PTR_REMIT_03', 'BUCKET_FINTECH', 0.0120, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-OTA-04-V1', 'PTR_OTA_04', 'BUCKET_OTA', 0.0125, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-COOP-05-V1', 'PTR_COOP_05', 'BUCKET_COOPERATIVE', 0.0100, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-BRANCH-06-V1', 'PTR_BRANCH_06', 'BUCKET_REGIONAL', 0.0090, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-MART-07-V1', 'PTR_MART_07', 'BUCKET_MODERN_CHANNEL', 0.0135, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-SWITCH-08-V1', 'PTR_SWITCH_08', 'BUCKET_SWITCHING_B2B', 0.0160, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR001-V1', 'VHR001', 'BUCKET_SERVER_TIER_1', 0.0080, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR002-V1', 'VHR002', 'BUCKET_SERVER_TIER_1', 0.0080, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR003-V1', 'VHR003', 'BUCKET_SERVER_TIER_1', 0.0080, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR004-V1', 'VHR004', 'BUCKET_SERVER_TIER_1', 0.0080, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR005-V1', 'VHR005', 'BUCKET_SERVER_TIER_1', 0.0080, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR006-V1', 'VHR006', 'BUCKET_SERVER_TIER_2', 0.0065, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR007-V1', 'VHR007', 'BUCKET_SERVER_TIER_2', 0.0065, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR008-V1', 'VHR008', 'BUCKET_SERVER_TIER_2', 0.0065, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR009-V1', 'VHR009', 'BUCKET_SERVER_TIER_2', 0.0065, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR010-V1', 'VHR010', 'BUCKET_SERVER_TIER_2', 0.0065, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR011-V1', 'VHR011', 'BUCKET_WHOLESALE', 0.0105, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR012-V1', 'VHR012', 'BUCKET_WHOLESALE', 0.0105, '1970-01-01 00:00:00+00', NULL, TRUE, 1),
    ('CTR-VHR013-V1', 'VHR013', 'BUCKET_WHOLESALE', 0.0105, '1970-01-01 00:00:00+00', NULL, TRUE, 1)
ON CONFLICT (partner_code, version_num) DO UPDATE SET
    contract_id = EXCLUDED.contract_id,
    partner_tier = EXCLUDED.partner_tier,
    custom_rebate_pct = EXCLUDED.custom_rebate_pct,
    valid_from = EXCLUDED.valid_from,
    valid_to = EXCLUDED.valid_to,
    is_current = EXCLUDED.is_current;

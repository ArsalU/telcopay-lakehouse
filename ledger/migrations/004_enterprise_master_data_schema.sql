-- =============================================================================
-- TelcoPay Lakehouse - Migration 004: Enterprise Master Data & OLTP Schema
-- Seeds 15 Canonical SKUs, 8 B2B Enterprise Partners, and 13 VoucherHub Resellers
-- =============================================================================

-- 1. Core OLTP Transactions Table (Source 1: TelcoPay Core OLTP)
CREATE TABLE IF NOT EXISTS public.transactions (
    tx_id                   VARCHAR(64) PRIMARY KEY,
    transaction_id          VARCHAR(64) NOT NULL,
    reference_number        VARCHAR(64) NOT NULL,
    transaction_timestamp   TIMESTAMPTZ NOT NULL,
    transaction_date        DATE NOT NULL,
    partner_id              VARCHAR(64) NOT NULL,
    partner_name            VARCHAR(128) NOT NULL,
    customer_id             VARCHAR(64) NOT NULL,
    customer_name           VARCHAR(128) NOT NULL,
    msisdn                  VARCHAR(32) NOT NULL,
    product_code            VARCHAR(64) NOT NULL,
    product_name            VARCHAR(128) NOT NULL,
    product_category        VARCHAR(32) NOT NULL,
    amount                  NUMERIC(18, 2) NOT NULL,
    customer_price          NUMERIC(18, 2) NOT NULL,
    hpp                     NUMERIC(18, 2) NOT NULL,
    mitra_fee               NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    status_code             VARCHAR(16) NOT NULL DEFAULT '00',
    status                  VARCHAR(32) NOT NULL DEFAULT 'SUCCESS',
    source_sheet_status     VARCHAR(32) NOT NULL DEFAULT 'SUCCESS',
    source_file_origin      VARCHAR(64) NOT NULL DEFAULT 'TELCOPAY_OLTP_CDC',
    voucher_code            VARCHAR(64) NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_transactions_date ON public.transactions(transaction_date);
CREATE INDEX IF NOT EXISTS idx_transactions_partner ON public.transactions(partner_id);
CREATE INDEX IF NOT EXISTS idx_transactions_product ON public.transactions(product_code);

-- 2. Master Pricing Tiers (`master_pricing_tiers`)
CREATE TABLE IF NOT EXISTS public.master_pricing_tiers (
    tier_code               VARCHAR(64) PRIMARY KEY,
    tier_name               VARCHAR(128) NOT NULL,
    business_line           VARCHAR(64) NOT NULL,
    tax_treatment           VARCHAR(32) NOT NULL DEFAULT 'PPN_11',
    rebate_pct              NUMERIC(6, 4) NOT NULL DEFAULT 0.0000,
    discount_idr            NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    is_active               BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO public.master_pricing_tiers (tier_code, tier_name, business_line, tax_treatment, rebate_pct, discount_idr)
VALUES
    ('BUCKET_ECOMMERCE', 'E-Commerce Mega Marketplace Tier', 'B2B_DIGITAL', 'PPN_11', 0.0150, 150.00),
    ('BUCKET_EWALLET', 'Digital E-Wallet SuperApp Tier', 'B2B_DIGITAL', 'PPN_11', 0.0140, 125.00),
    ('BUCKET_FINTECH', 'Interbank Remittance & Fintech Tier', 'B2B_FINTECH', 'PPN_11', 0.0120, 100.00),
    ('BUCKET_OTA', 'Online Travel Aggregator Tier', 'B2B_DIGITAL', 'PPN_11', 0.0125, 110.00),
    ('BUCKET_COOPERATIVE', 'Regional Credit Union & Co-op Tier', 'TRADITIONAL_COOP', 'PPN_11', 0.0100, 75.00),
    ('BUCKET_REGIONAL', 'TelcoPay Regional Branch Distributor Tier', 'REGIONAL_DIST', 'PPN_11', 0.0090, 60.00),
    ('BUCKET_MODERN_CHANNEL', 'Modern Minimarket Retail Chain Tier', 'MODERN_RETAIL', 'PPN_11', 0.0135, 120.00),
    ('BUCKET_SWITCHING_B2B', 'B2B Payment Switching Gateway Tier', 'SWITCHING', 'PPN_11', 0.0160, 175.00),
    ('BUCKET_TELCO_DIRECT', 'Direct Carrier Interconnect Override Tier', 'TELCO_DIRECT', 'PPN_11', 0.0110, 90.00),
    ('BUCKET_SERVER_TIER_1', 'VoucherHub Metro Server Reseller Tier 1', 'RESELLER_SERVER', 'PPN_11', 0.0080, 50.00),
    ('BUCKET_SERVER_TIER_2', 'VoucherHub Regional Server Reseller Tier 2', 'RESELLER_SERVER', 'PPN_11', 0.0065, 35.00),
    ('BUCKET_WHOLESALE', 'VoucherHub Wholesale Aggregator Tier', 'RESELLER_WHOLESALE', 'PPN_11', 0.0105, 80.00),
    ('BUCKET_STANDARD', 'Standard Baseline Commercial Tier', 'B2B_STANDARD', 'PPN_11', 0.0050, 25.00)
ON CONFLICT (tier_code) DO UPDATE SET
    tier_name = EXCLUDED.tier_name,
    business_line = EXCLUDED.business_line,
    rebate_pct = EXCLUDED.rebate_pct,
    discount_idr = EXCLUDED.discount_idr;

-- 3. Master Products Catalog (`master_products`)
CREATE TABLE IF NOT EXISTS public.master_products (
    product_record_id       BIGSERIAL PRIMARY KEY,
    sku_code                VARCHAR(64) NOT NULL,
    product_name            VARCHAR(128) NOT NULL,
    category                VARCHAR(32) NOT NULL,
    denom_idr               NUMERIC(18, 2) NOT NULL,
    hpp_biller              NUMERIC(18, 2) NOT NULL,
    harga_jual              NUMERIC(18, 2) NOT NULL,
    biller_code             VARCHAR(32) NOT NULL DEFAULT 'BILLER_CORETELCO',
    is_active               BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_master_products_sku_v1 UNIQUE (sku_code)
);

INSERT INTO public.master_products (sku_code, product_name, category, denom_idr, hpp_biller, harga_jual, biller_code)
VALUES
    ('TP-PULSA-5K', 'CoreTelco Airtime 5K', 'PULSA', 5000.00, 4850.00, 5150.00, 'BILLER_CORETELCO'),
    ('TP-PULSA-10K', 'CoreTelco Airtime 10K', 'PULSA', 10000.00, 9700.00, 10150.00, 'BILLER_CORETELCO'),
    ('TP-PULSA-25K', 'CoreTelco Airtime 25K', 'PULSA', 25000.00, 24250.00, 25100.00, 'BILLER_CORETELCO'),
    ('TP-PULSA-50K', 'CoreTelco Airtime 50K', 'PULSA', 50000.00, 48500.00, 50050.00, 'BILLER_CORETELCO'),
    ('TP-PULSA-100K', 'CoreTelco Airtime 100K', 'PULSA', 100000.00, 97000.00, 99900.00, 'BILLER_CORETELCO'),
    ('TP-DATA-1GB', 'CoreTelco Data 1GB 7D', 'DATA', 15000.00, 13800.00, 14900.00, 'BILLER_CORETELCO'),
    ('TP-DATA-5GB', 'CoreTelco Data 5GB 30D', 'DATA', 45000.00, 41500.00, 44500.00, 'BILLER_CORETELCO'),
    ('TP-DATA-10GB', 'CoreTelco Data 10GB 30D', 'DATA', 75000.00, 69000.00, 74000.00, 'BILLER_CORETELCO'),
    ('TP-DATA-25GB', 'CoreTelco Data 25GB 30D', 'DATA', 125000.00, 115000.00, 123500.00, 'BILLER_CORETELCO'),
    ('TP-DATA-50GB', 'CoreTelco Data 50GB 30D', 'DATA', 200000.00, 184000.00, 197000.00, 'BILLER_CORETELCO'),
    ('CW-PULSA-25K', 'CellWave Airtime 25K', 'PULSA', 25000.00, 24100.00, 25000.00, 'BILLER_CELLWAVE'),
    ('CW-DATA-10GB', 'CellWave Data 10GB 30D', 'DATA', 70000.00, 64500.00, 69000.00, 'BILLER_CELLWAVE'),
    ('TP-DIGI-STREAM', 'StreamMax Video Pass 30D', 'DIGITAL', 49000.00, 44000.00, 48000.00, 'BILLER_CORETELCO'),
    ('TP-DIGI-GAME', 'GamePass Pro Voucher 7D', 'DIGITAL', 30000.00, 27000.00, 29500.00, 'BILLER_CORETELCO'),
    ('TP-ROAM-ASIA', 'CoreTelco RoamPass Asia 7D', 'ROAMING', 150000.00, 138000.00, 148000.00, 'BILLER_CORETELCO')
ON CONFLICT (sku_code) DO UPDATE SET
    product_name = EXCLUDED.product_name,
    category = EXCLUDED.category,
    denom_idr = EXCLUDED.denom_idr,
    hpp_biller = EXCLUDED.hpp_biller,
    harga_jual = EXCLUDED.harga_jual,
    biller_code = EXCLUDED.biller_code;

-- 4. Master Partners Directory (`master_partners`)
CREATE TABLE IF NOT EXISTS public.master_partners (
    partner_code            VARCHAR(64) PRIMARY KEY,
    legacy_partner_id       VARCHAR(64) NOT NULL,
    partner_name            VARCHAR(128) NOT NULL,
    business_archetype      VARCHAR(64) NOT NULL,
    organization_code       VARCHAR(32) NOT NULL DEFAULT 'TELCOPAY' CHECK (organization_code IN ('TELCOPAY', 'VOUCHERHUB')),
    assigned_tier           VARCHAR(64) NOT NULL REFERENCES public.master_pricing_tiers(tier_code),
    settlement_bank_code    VARCHAR(16) NOT NULL DEFAULT 'BNV',
    region                  VARCHAR(64) NOT NULL DEFAULT 'National',
    is_active               BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO public.master_partners (
    partner_code, legacy_partner_id, partner_name, business_archetype,
    organization_code, assigned_tier, settlement_bank_code, region
)
VALUES
    -- 8 Canonical B2B Enterprise Partners (TELCOPAY)
    ('PTR_ECOMM_01', '704020', 'ShopAgora Marketplace', 'E-Commerce Marketplace', 'TELCOPAY', 'BUCKET_ECOMMERCE', 'BNV', 'National'),
    ('PTR_WALLET_02', '718020', 'PocketPay E-Wallet', 'Digital E-Wallet App', 'TELCOPAY', 'BUCKET_EWALLET', 'BNV', 'National'),
    ('PTR_REMIT_03', '717004', 'QuickSwitch Remit', 'Interbank Remittance App', 'TELCOPAY', 'BUCKET_FINTECH', 'BNV', 'National'),
    ('PTR_OTA_04', '00B20', 'SkyBook Travel OTA', 'Online Travel Agent (OTA)', 'TELCOPAY', 'BUCKET_OTA', 'FCSB', 'National'),
    ('PTR_COOP_05', '703011', 'Koperasi Mitra Simulasi', 'Regional Credit Union / Co-op', 'TELCOPAY', 'BUCKET_COOPERATIVE', 'BNV', 'East Region'),
    ('PTR_BRANCH_06', '718016', 'TelcoPay Regional West', 'Regional Branch Distributor', 'TELCOPAY', 'BUCKET_REGIONAL', 'FCSB', 'West Region'),
    ('PTR_MART_07', 'PTR_MART_07', 'MiniMart Retail Mock', 'Modern Minimarket Chain', 'TELCOPAY', 'BUCKET_MODERN_CHANNEL', 'BNV', 'National'),
    ('PTR_SWITCH_08', 'PTR_SWITCH_08', 'SwitchNet B2B Gateway', 'B2B Payment Switching Gateway', 'TELCOPAY', 'BUCKET_SWITCHING_B2B', 'FCSB', 'National'),
    -- 13 Canonical VoucherHub Server Resellers (VHR001 - VHR013)
    ('VHR001', 'VHR001', 'VoucherKiosk 01 (Metro)', 'Server Reseller Metro', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_1', 'BNV', 'Metro Zone'),
    ('VHR002', 'VHR002', 'VoucherKiosk 02 (Metro)', 'Server Reseller Metro', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_1', 'BNV', 'Metro Zone'),
    ('VHR003', 'VHR003', 'VoucherKiosk 03 (Metro)', 'Server Reseller Metro', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_1', 'BNV', 'Metro Zone'),
    ('VHR004', 'VHR004', 'VoucherKiosk 04 (Metro)', 'Server Reseller Metro', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_1', 'BNV', 'Metro Zone'),
    ('VHR005', 'VHR005', 'VoucherKiosk 05 (Metro)', 'Server Reseller Metro', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_1', 'BNV', 'Metro Zone'),
    ('VHR006', 'VHR006', 'VoucherKiosk 06 (Regional)', 'Server Reseller Regional', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_2', 'FCSB', 'Regional Zone'),
    ('VHR007', 'VHR007', 'VoucherKiosk 07 (Regional)', 'Server Reseller Regional', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_2', 'FCSB', 'Regional Zone'),
    ('VHR008', 'VHR008', 'VoucherKiosk 08 (Regional)', 'Server Reseller Regional', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_2', 'FCSB', 'Regional Zone'),
    ('VHR009', 'VHR009', 'VoucherKiosk 09 (Regional)', 'Server Reseller Regional', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_2', 'FCSB', 'Regional Zone'),
    ('VHR010', 'VHR010', 'VoucherKiosk 10 (Regional)', 'Server Reseller Regional', 'VOUCHERHUB', 'BUCKET_SERVER_TIER_2', 'FCSB', 'Regional Zone'),
    ('VHR011', 'VHR011', 'VoucherKiosk 11 (Wholesale)', 'Server Reseller Wholesale', 'VOUCHERHUB', 'BUCKET_WHOLESALE', 'FCSB', 'Wholesale Zone'),
    ('VHR012', 'VHR012', 'VoucherKiosk 12 (Wholesale)', 'Server Reseller Wholesale', 'VOUCHERHUB', 'BUCKET_WHOLESALE', 'FCSB', 'Wholesale Zone'),
    ('VHR013', 'VHR013', 'VoucherKiosk 13 (Wholesale)', 'Server Reseller Wholesale', 'VOUCHERHUB', 'BUCKET_WHOLESALE', 'FCSB', 'Wholesale Zone')
ON CONFLICT (partner_code) DO UPDATE SET
    legacy_partner_id = EXCLUDED.legacy_partner_id,
    partner_name = EXCLUDED.partner_name,
    business_archetype = EXCLUDED.business_archetype,
    organization_code = EXCLUDED.organization_code,
    assigned_tier = EXCLUDED.assigned_tier,
    settlement_bank_code = EXCLUDED.settlement_bank_code,
    region = EXCLUDED.region;

-- 5. Master Partner Contracts (`master_partner_contracts`)
CREATE TABLE IF NOT EXISTS public.master_partner_contracts (
    contract_record_id      BIGSERIAL PRIMARY KEY,
    contract_id             VARCHAR(64) NOT NULL,
    partner_code            VARCHAR(64) NOT NULL REFERENCES public.master_partners(partner_code),
    partner_tier            VARCHAR(64) NOT NULL REFERENCES public.master_pricing_tiers(tier_code),
    custom_rebate_pct       NUMERIC(6, 4) NOT NULL DEFAULT 0.0100,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 6. Master Biller Top-Up Confirmations (`master_biller_topup_confirmations` - Leg 5)
CREATE TABLE IF NOT EXISTS public.master_biller_topup_confirmations (
    confirmation_id         VARCHAR(64) PRIMARY KEY,
    settlement_date         DATE NOT NULL,
    biller_code             VARCHAR(32) NOT NULL,
    bank_code               VARCHAR(16) NOT NULL,
    bank_reference          VARCHAR(128) NOT NULL,
    confirmed_topup_idr     NUMERIC(18, 2) NOT NULL CHECK (confirmed_topup_idr > 0),
    confirmed_at            TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_biller_topup_conf_date ON public.master_biller_topup_confirmations(settlement_date);

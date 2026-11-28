-- =============================================================================
-- TelcoPay Lakehouse - Migration 001: Initial Double-Entry Ledger Schema
-- Immutable Accounting Book of Record (Leg 1) & 16-Account Telecom COA
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 1. Chart of Accounts (COA)
CREATE TABLE IF NOT EXISTS accounts (
    account_code        VARCHAR(16) PRIMARY KEY,
    account_name        VARCHAR(128) NOT NULL,
    account_type        VARCHAR(16) NOT NULL CHECK (account_type IN ('ASSET', 'LIABILITY', 'EQUITY', 'REVENUE', 'EXPENSE')),
    normal_balance      VARCHAR(8) NOT NULL CHECK (normal_balance IN ('DEBIT', 'CREDIT')),
    role_description    VARCHAR(255) NOT NULL,
    currency            VARCHAR(3) NOT NULL DEFAULT 'IDR',
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Account Balances (Pessimistic Locking & Running Snapshot)
CREATE TABLE IF NOT EXISTS account_balances (
    account_code        VARCHAR(16) PRIMARY KEY REFERENCES accounts(account_code),
    debit_total         NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (debit_total >= 0),
    credit_total        NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (credit_total >= 0),
    net_balance         NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    version             BIGINT NOT NULL DEFAULT 1,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Journal Entries (Transaction Header / Envelope)
CREATE TABLE IF NOT EXISTS journal_entries (
    journal_id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key     VARCHAR(128) NOT NULL UNIQUE,
    reference_id        VARCHAR(128) NOT NULL,
    event_type          VARCHAR(32) NOT NULL CHECK (event_type IN (
                            'PARTNER_TOPUP',
                            'BILLER_REPLENISH',
                            'TELCO_SALE_CLEARING',
                            'REVERSAL',
                            'ADJUSTMENT'
                        )),
    organization_code   VARCHAR(32) NOT NULL DEFAULT 'TELCOPAY' CHECK (organization_code IN ('TELCOPAY', 'VOUCHERHUB')),
    partner_code        VARCHAR(64) NULL,
    description         TEXT NOT NULL,
    effective_date      DATE NOT NULL,
    status              VARCHAR(16) NOT NULL DEFAULT 'POSTED' CHECK (status IN ('POSTED', 'REVERSED')),
    reversed_by_id      UUID NULL REFERENCES journal_entries(journal_id),
    reversal_of_id      UUID NULL REFERENCES journal_entries(journal_id),
    metadata_json       JSONB NOT NULL DEFAULT '{}'::jsonb,
    posted_at           TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_journal_entries_effective_date ON journal_entries(effective_date, status);
CREATE INDEX IF NOT EXISTS idx_journal_entries_org_date ON journal_entries(organization_code, effective_date);
CREATE INDEX IF NOT EXISTS idx_journal_entries_reference ON journal_entries(reference_id);

-- 4. Postings (Immutable Double-Entry Ledger Lines)
CREATE TABLE IF NOT EXISTS postings (
    posting_id          BIGSERIAL PRIMARY KEY,
    journal_id          UUID NOT NULL REFERENCES journal_entries(journal_id),
    account_code        VARCHAR(16) NOT NULL REFERENCES accounts(account_code),
    direction           VARCHAR(8) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount              NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    signed_amount       NUMERIC(18, 2) GENERATED ALWAYS AS (
                            CASE WHEN direction = 'DEBIT' THEN amount ELSE -amount END
                        ) STORED,
    currency            VARCHAR(3) NOT NULL DEFAULT 'IDR',
    line_memo           VARCHAR(255) NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_postings_journal_id ON postings(journal_id);
CREATE INDEX IF NOT EXISTS idx_postings_account_code ON postings(account_code, created_at);

-- 5. Deferred Constraint Trigger: Enforce Zero-Sum Double-Entry Invariant
-- Every journal_entry must have >= 2 postings and SUM(DEBIT) - SUM(CREDIT) == 0.00
CREATE OR REPLACE FUNCTION enforce_balanced_journal_entry()
RETURNS TRIGGER AS $$
DECLARE
    v_journal_id    UUID;
    v_line_count    INT;
    v_net_sum       NUMERIC(18, 2);
BEGIN
    v_journal_id := COALESCE(NEW.journal_id, OLD.journal_id);

    SELECT
        COUNT(*),
        COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE -amount END), 0.00)
    INTO v_line_count, v_net_sum
    FROM postings
    WHERE journal_id = v_journal_id;

    IF v_line_count < 2 THEN
        RAISE EXCEPTION 'DOUBLE_ENTRY_VIOLATION: Journal entry % requires at least 2 postings (found %)',
            v_journal_id, v_line_count;
    END IF;

    IF v_net_sum <> 0.00 THEN
        RAISE EXCEPTION 'ZERO_SUM_VIOLATION: Journal entry % is unbalanced (net signed sum = %)',
            v_journal_id, v_net_sum;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_enforce_balanced_journal ON postings;
CREATE CONSTRAINT TRIGGER trg_enforce_balanced_journal
AFTER INSERT ON postings
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION enforce_balanced_journal_entry();

DROP TRIGGER IF EXISTS trg_enforce_journal_has_postings ON journal_entries;
CREATE CONSTRAINT TRIGGER trg_enforce_journal_has_postings
AFTER INSERT ON journal_entries
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION enforce_balanced_journal_entry();

-- =============================================================================
-- 6. Seed the 16 Canonical TelcoPay Lakehouse Chart of Accounts (COA 1110-5120)
-- =============================================================================
INSERT INTO accounts (account_code, account_name, account_type, normal_balance, role_description)
VALUES
    ('1110', 'Cash & Bank Settlement Control', 'ASSET', 'DEBIT', 'Parent Cash Control'),
    ('1111', 'Cash in Bank - Bank Nusantara Virtual (BNV)', 'ASSET', 'DEBIT', 'Leg 4 Bank Settlement (BNV Indonesian CSV)'),
    ('1112', 'Cash in Bank - First Commercial Settlement Bank (FCSB)', 'ASSET', 'DEBIT', 'Leg 4 Bank Settlement (FCSB English MCM CSV)'),
    ('1120', 'Accounts Receivable - B2B Enterprise Partners', 'ASSET', 'DEBIT', 'Postpaid Partner Receivables (ShopAgora, SkyBook, etc.)'),
    ('1130', 'Prepaid Inventory Deposit - CoreTelco Carrier', 'ASSET', 'DEBIT', 'Leg 3 Upstream Biller Deposit (BILLER_CORETELCO)'),
    ('1131', 'Prepaid Inventory Deposit - CellWave Direct Carrier', 'ASSET', 'DEBIT', 'Leg 3 Secondary Carrier Deposit (BILLER_CELLWAVE)'),
    ('1140', 'Settlement Clearing Account - In-Transit', 'ASSET', 'DEBIT', 'Interbank / T+1 Settlement Suspense'),
    ('2110', 'Partner Prepaid Wallet Liability - TelcoPay Core', 'LIABILITY', 'CREDIT', 'Leg 1 & Leg 2 Partner Deposit Liability (TELCOPAY)'),
    ('2115', 'Reseller Server Deposit Liability - VoucherHub', 'LIABILITY', 'CREDIT', 'Leg 1 & Leg 2 Secondary Server Liability (VOUCHERHUB)'),
    ('2120', 'Accounts Payable - Upstream Telco Billers', 'LIABILITY', 'CREDIT', 'Biller Settlement Payable'),
    ('2130', 'VAT Output Tax Payable (PPN)', 'LIABILITY', 'CREDIT', 'Tax Liability'),
    ('3110', 'Retained Earnings - TelcoPay Clearing', 'EQUITY', 'CREDIT', 'Core Equity'),
    ('4110', 'Gross Telecom Distribution Revenue - TelcoPay', 'REVENUE', 'CREDIT', 'Leg 1 & Leg 2 Gross Sales (TELCOPAY)'),
    ('4115', 'Gross Reseller Distribution Revenue - VoucherHub', 'REVENUE', 'CREDIT', 'Leg 1 & Leg 2 Gross Sales (VOUCHERHUB)'),
    ('5110', 'Cost of Goods Sold (COGS) - CoreTelco Wholesale HPP', 'EXPENSE', 'DEBIT', 'Leg 1 & Leg 3 Wholesale Biller Cost'),
    ('5120', 'Partner Tier Rebate & Commission Expense', 'EXPENSE', 'DEBIT', 'Tier Margin Discount (BUCKET_*)')
ON CONFLICT (account_code) DO UPDATE SET
    account_name = EXCLUDED.account_name,
    account_type = EXCLUDED.account_type,
    normal_balance = EXCLUDED.normal_balance,
    role_description = EXCLUDED.role_description;

-- Initialize account_balances for all 16 COA accounts
INSERT INTO account_balances (account_code, debit_total, credit_total, net_balance, version)
SELECT account_code, 0.00, 0.00, 0.00, 1
FROM accounts
ON CONFLICT (account_code) DO NOTHING;

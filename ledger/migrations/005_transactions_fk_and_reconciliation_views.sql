-- =============================================================================
-- TelcoPay Lakehouse - Migration 005: Transactions FKs & Clearing Views
-- Adds multi-tenant organization_code, biller_code, wholesale_cost_hpp, and
-- ledger_journal_id to public.transactions.
-- =============================================================================

ALTER TABLE public.transactions
    ADD COLUMN IF NOT EXISTS organization_code VARCHAR(32) NOT NULL DEFAULT 'TELCOPAY',
    ADD COLUMN IF NOT EXISTS biller_code VARCHAR(32) NOT NULL DEFAULT 'BILLER_CORETELCO',
    ADD COLUMN IF NOT EXISTS wholesale_cost_hpp NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    ADD COLUMN IF NOT EXISTS ledger_journal_id UUID NULL REFERENCES public.journal_entries(journal_id);

CREATE INDEX IF NOT EXISTS idx_transactions_org_date
    ON public.transactions(organization_code, transaction_date);

CREATE INDEX IF NOT EXISTS idx_transactions_ledger_journal
    ON public.transactions(ledger_journal_id) WHERE ledger_journal_id IS NOT NULL;

-- Daily Double-Entry Ledger Clearing Summary View (Leg 1 Book of Record)
CREATE OR REPLACE VIEW public.v_daily_ledger_clearing_summary AS
SELECT
    je.effective_date AS settlement_date,
    SUM(CASE WHEN p.account_code IN ('4110', '4115') AND p.direction = 'CREDIT' THEN p.amount
             WHEN p.account_code IN ('4110', '4115') AND p.direction = 'DEBIT' THEN -p.amount
             ELSE 0.00 END) AS ledger_total_revenue_idr,
    SUM(CASE WHEN p.account_code = '4110' AND p.direction = 'CREDIT' THEN p.amount
             WHEN p.account_code = '4110' AND p.direction = 'DEBIT' THEN -p.amount
             ELSE 0.00 END) AS ledger_telcopay_revenue_idr,
    SUM(CASE WHEN p.account_code = '4115' AND p.direction = 'CREDIT' THEN p.amount
             WHEN p.account_code = '4115' AND p.direction = 'DEBIT' THEN -p.amount
             ELSE 0.00 END) AS ledger_voucherhub_revenue_idr,
    SUM(CASE WHEN p.account_code = '5110' AND p.direction = 'DEBIT' THEN p.amount
             WHEN p.account_code = '5110' AND p.direction = 'CREDIT' THEN -p.amount
             ELSE 0.00 END) AS ledger_total_cogs_hpp_idr,
    SUM(CASE WHEN p.account_code IN ('1111', '1112') AND p.direction = 'DEBIT' THEN p.amount
             WHEN p.account_code IN ('1111', '1112') AND p.direction = 'CREDIT' THEN -p.amount
             ELSE 0.00 END) AS ledger_net_bank_cash_change_idr,
    SUM(CASE WHEN p.account_code IN ('1111', '1112') AND p.direction = 'DEBIT' THEN p.amount
             ELSE 0.00 END) AS ledger_partner_topup_cash_in_idr,
    SUM(CASE WHEN p.account_code IN ('1111', '1112') AND p.direction = 'CREDIT' THEN p.amount
             ELSE 0.00 END) AS ledger_biller_replenish_cash_out_idr
FROM public.journal_entries je
JOIN public.postings p ON p.journal_id = je.journal_id
GROUP BY je.effective_date;

-- =============================================================================
-- TelcoPay Lakehouse - Migration 007: Per-Partner Balance Snapshot Table
-- Maintains an O(1) running wallet balance per (organization_code, partner_code)
-- for accounts 2110 (TELCOPAY) and 2115 (VOUCHERHUB) via statement-level trigger,
-- eliminating full-table scans on public.postings during NRT runway snapshots.
-- Preserves all ledger/common/posting.py public signatures (Guardrail G-04).
-- =============================================================================

CREATE TABLE IF NOT EXISTS public.partner_balances (
    organization_code   VARCHAR(32) NOT NULL,
    partner_code        VARCHAR(64) NOT NULL,
    debit_total         NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (debit_total >= 0),
    credit_total        NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (credit_total >= 0),
    net_balance         NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    version             BIGINT NOT NULL DEFAULT 1,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (organization_code, partner_code)
);

CREATE OR REPLACE FUNCTION public.sync_partner_balances_from_postings()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO public.partner_balances (
        organization_code,
        partner_code,
        debit_total,
        credit_total,
        net_balance,
        version,
        updated_at
    )
    SELECT
        je.organization_code,
        je.partner_code,
        COALESCE(SUM(CASE WHEN np.direction = 'DEBIT' THEN np.amount ELSE 0.00 END), 0.00) AS debit_delta,
        COALESCE(SUM(CASE WHEN np.direction = 'CREDIT' THEN np.amount ELSE 0.00 END), 0.00) AS credit_delta,
        COALESCE(SUM(CASE WHEN np.direction = 'CREDIT' THEN np.amount ELSE -np.amount END), 0.00) AS net_delta,
        COUNT(*)::BIGINT AS version_inc,
        CURRENT_TIMESTAMP
    FROM new_postings np
    JOIN public.journal_entries je
      ON je.journal_id = np.journal_id
    WHERE np.account_code IN ('2110', '2115')
      AND je.partner_code IS NOT NULL
      AND je.partner_code <> ''
    GROUP BY je.organization_code, je.partner_code
    ORDER BY je.organization_code, je.partner_code
    ON CONFLICT (organization_code, partner_code) DO UPDATE SET
        debit_total  = public.partner_balances.debit_total + EXCLUDED.debit_total,
        credit_total = public.partner_balances.credit_total + EXCLUDED.credit_total,
        net_balance  = (public.partner_balances.credit_total + EXCLUDED.credit_total)
                     - (public.partner_balances.debit_total + EXCLUDED.debit_total),
        version      = public.partner_balances.version + EXCLUDED.version,
        updated_at   = CURRENT_TIMESTAMP;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sync_partner_balances_after_insert ON public.postings;
CREATE TRIGGER trg_sync_partner_balances_after_insert
AFTER INSERT ON public.postings
REFERENCING NEW TABLE AS new_postings
FOR EACH STATEMENT
EXECUTE FUNCTION public.sync_partner_balances_from_postings();

-- One-time idempotent backfill when upgrading an existing ledger database
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM public.partner_balances LIMIT 1) THEN
        INSERT INTO public.partner_balances (
            organization_code,
            partner_code,
            debit_total,
            credit_total,
            net_balance,
            version,
            updated_at
        )
        SELECT
            je.organization_code,
            je.partner_code,
            COALESCE(SUM(CASE WHEN p.direction = 'DEBIT' THEN p.amount ELSE 0.00 END), 0.00) AS debit_total,
            COALESCE(SUM(CASE WHEN p.direction = 'CREDIT' THEN p.amount ELSE 0.00 END), 0.00) AS credit_total,
            COALESCE(SUM(CASE WHEN p.direction = 'CREDIT' THEN p.amount ELSE -p.amount END), 0.00) AS net_balance,
            COUNT(*)::BIGINT AS version,
            CURRENT_TIMESTAMP
        FROM public.postings p
        JOIN public.journal_entries je
          ON je.journal_id = p.journal_id
        WHERE p.account_code IN ('2110', '2115')
          AND je.partner_code IS NOT NULL
          AND je.partner_code <> ''
        GROUP BY je.organization_code, je.partner_code
        ORDER BY je.organization_code, je.partner_code
        ON CONFLICT (organization_code, partner_code) DO NOTHING;
    END IF;
END $$;

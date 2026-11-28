-- =============================================================================
-- TelcoPay Lakehouse - Migration 002: Ledger Immutability & Cryptographic Audit DMZ
-- Enforces Append-Only Ledger Semantics + Ed25519 / RFC 8785 JCS / SHA-256 Chain
-- =============================================================================

-- 1. Immutability Guard for postings (Strictly Append-Only: No UPDATE or DELETE)
CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_TABLE_NAME = 'postings' THEN
        RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: % is strictly prohibited on postings table (posting_id=%)',
            TG_OP, OLD.posting_id;
    ELSIF TG_TABLE_NAME = 'journal_entries' THEN
        IF TG_OP = 'DELETE' THEN
            RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: DELETE is strictly prohibited on journal_entries (journal_id=%)',
                OLD.journal_id;
        END IF;
        -- On journal_entries UPDATE, only status ('POSTED' -> 'REVERSED') and reversed_by_id may transition once
        IF OLD.status = 'REVERSED' THEN
            RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: Journal entry % is already REVERSED and cannot be modified',
                OLD.journal_id;
        END IF;
        IF NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
           OR NEW.reference_id IS DISTINCT FROM OLD.reference_id
           OR NEW.event_type IS DISTINCT FROM OLD.event_type
           OR NEW.organization_code IS DISTINCT FROM OLD.organization_code
           OR NEW.effective_date IS DISTINCT FROM OLD.effective_date
           OR NEW.reversal_of_id IS DISTINCT FROM OLD.reversal_of_id
           OR NEW.posted_at IS DISTINCT FROM OLD.posted_at THEN
            RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: Core financial fields on journal_entries (%) cannot be mutated',
                OLD.journal_id;
        END IF;
        IF NOT (OLD.status = 'POSTED' AND NEW.status = 'REVERSED' AND NEW.reversed_by_id IS NOT NULL) THEN
            RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: Only POSTED -> REVERSED transition with reversed_by_id is permitted on journal_entries (%)',
                OLD.journal_id;
        END IF;
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'IMMUTABILITY_VIOLATION: Mutation prohibited on %', TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_prevent_postings_mutation ON postings;
CREATE TRIGGER trg_prevent_postings_mutation
BEFORE UPDATE OR DELETE ON postings
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

DROP TRIGGER IF EXISTS trg_prevent_journal_mutation ON journal_entries;
CREATE TRIGGER trg_prevent_journal_mutation
BEFORE UPDATE OR DELETE ON journal_entries
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

-- 2. Cryptographic Audit DMZ Table (security_audit_events)
CREATE TABLE IF NOT EXISTS security_audit_events (
    seq_no              BIGSERIAL PRIMARY KEY,
    event_id            UUID NOT NULL UNIQUE DEFAULT uuid_generate_v4(),
    event_type          VARCHAR(64) NOT NULL,
    actor               VARCHAR(64) NOT NULL DEFAULT 'SYSTEM',
    journal_id          UUID NULL REFERENCES journal_entries(journal_id),
    payload_jcs         TEXT NOT NULL,
    prev_event_hash     VARCHAR(72) NOT NULL,
    event_hash          CHAR(64) NOT NULL UNIQUE,
    ed25519_public_key  CHAR(64) NOT NULL,
    ed25519_signature   CHAR(128) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_security_audit_events_journal ON security_audit_events(journal_id);
CREATE INDEX IF NOT EXISTS idx_security_audit_events_hash ON security_audit_events(event_hash);

-- 3. Immutability Guard on security_audit_events (No UPDATE or DELETE)
CREATE OR REPLACE FUNCTION prevent_audit_dmz_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'AUDIT_DMZ_TAMPER_DETECTED: % is strictly prohibited on security_audit_events (seq_no=%)',
        TG_OP, OLD.seq_no;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_prevent_audit_dmz_mutation ON security_audit_events;
CREATE TRIGGER trg_prevent_audit_dmz_mutation
BEFORE UPDATE OR DELETE ON security_audit_events
FOR EACH ROW EXECUTE FUNCTION prevent_audit_dmz_mutation();

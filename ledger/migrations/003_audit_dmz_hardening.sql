-- =============================================================================
-- TelcoPay Lakehouse - Migration 003: Cryptographic Audit DMZ Hardening
-- Blocks TRUNCATE across Ledger & DMZ tables and enforces monotonic hash chain
-- =============================================================================

-- 1. Statement-level TRUNCATE protection across all immutable tables
CREATE OR REPLACE FUNCTION prevent_ledger_truncate()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'AUDIT_DMZ_TAMPER_DETECTED: TRUNCATE is strictly prohibited on immutable table %',
        TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_no_truncate_postings ON postings;
CREATE TRIGGER trg_no_truncate_postings
BEFORE TRUNCATE ON postings
FOR EACH STATEMENT EXECUTE FUNCTION prevent_ledger_truncate();

DROP TRIGGER IF EXISTS trg_no_truncate_journal_entries ON journal_entries;
CREATE TRIGGER trg_no_truncate_journal_entries
BEFORE TRUNCATE ON journal_entries
FOR EACH STATEMENT EXECUTE FUNCTION prevent_ledger_truncate();

DROP TRIGGER IF EXISTS trg_no_truncate_security_audit_events ON security_audit_events;
CREATE TRIGGER trg_no_truncate_security_audit_events
BEFORE TRUNCATE ON security_audit_events
FOR EACH STATEMENT EXECUTE FUNCTION prevent_ledger_truncate();

-- 2. Enforce Monotonic Hash-Chain Continuity on security_audit_events INSERT
CREATE OR REPLACE FUNCTION enforce_audit_hash_chain_continuity()
RETURNS TRIGGER AS $$
DECLARE
    v_last_seq_no       BIGINT;
    v_last_event_hash   VARCHAR(72);
    v_genesis_hash       CONSTANT VARCHAR(72) := 'GENESIS_0000000000000000000000000000000000000000000000000000000000000000';
BEGIN
    SELECT seq_no, event_hash
    INTO v_last_seq_no, v_last_event_hash
    FROM security_audit_events
    ORDER BY seq_no DESC
    LIMIT 1;

    IF v_last_seq_no IS NULL THEN
        IF NEW.prev_event_hash <> v_genesis_hash THEN
            RAISE EXCEPTION 'HASH_CHAIN_VIOLATION: Genesis event must have prev_event_hash = %, got %',
                v_genesis_hash, NEW.prev_event_hash;
        END IF;
    ELSE
        IF NEW.prev_event_hash <> v_last_event_hash THEN
            RAISE EXCEPTION 'HASH_CHAIN_VIOLATION: Broken hash chain at seq_no after % (expected prev_event_hash=%, got %)',
                v_last_seq_no, v_last_event_hash, NEW.prev_event_hash;
        END IF;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_enforce_audit_hash_chain ON security_audit_events;
CREATE TRIGGER trg_enforce_audit_hash_chain
BEFORE INSERT ON security_audit_events
FOR EACH ROW EXECUTE FUNCTION enforce_audit_hash_chain_continuity();

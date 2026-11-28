# RFC 03: Cryptographic Audit DMZ (Ed25519 + RFC 8785 JCS + SHA-256 Chain)

> **Status**: Ratified & Implemented  
> **Implementation**: `ledger/migrations/002_ledger_immutability_and_audit_dmz.sql`, `003_audit_dmz_hardening.sql`, `ledger/common/crypto_audit.py`, `scripts/verify_audit_chain.py`

---

## 1. Threat Model & Non-Repudiation Goal

Even if a privileged operator compromises the OLTP database credentials, any silent tampering with historical financial journal entries must be mathematically detectable.

## 2. Three-Stage Cryptographic Sealing Protocol

Every committed `journal_entries` record is sealed into `audit_dmz.sealed_journal_chain` using:

1. **RFC 8785 JSON Canonicalization Scheme (JCS)**:
   - Deterministically serializes `(entry_id, idempotency_key, tx_id, organization_code, effective_date, reference_type, total_debit, total_credit, postings)` with lexicographically sorted keys, UTF-8 encoding, and zero whitespace.
   - `payload_hash = SHA256(canonical_json_bytes)`.
2. **Monotonic SHA-256 Hash Chaining**:
   - Sequence `chain_seq = 1` anchors to `GENESIS_PREV_HASH = "0" * 64` (enforced by database `CHECK` constraint `chk_genesis_prev_hash`).
   - Every subsequent seal (`chain_seq = N`) links to the previous record's `record_hash`:
     $$\text{record\_hash}_N = \text{SHA256}(\text{chain\_seq}_N \parallel \text{entry\_id}_N \parallel \text{payload\_hash}_N \parallel \text{prev\_hash}_N)$$
   - Database trigger `trg_verify_chain_continuity` verifies `NEW.prev_hash == prior.record_hash` inside PostgreSQL before allowing the insert.
3. **Ed25519 Asymmetric Digital Signature**:
   - Signs `record_hash` using the sealer's Ed25519 private key and stores `ed25519_signature` + `signer_public_key` (`64` hex chars) in `audit_dmz.sealed_journal_chain`.

## 3. Out-of-Band Verification (`scripts/verify_audit_chain.py`)

`python scripts/verify_audit_chain.py` recomputes every JCS payload hash, verifies the monotonic `prev_hash -> record_hash` chain from Genesis (`0x00..00`), and validates every Ed25519 signature against `signer_public_key`.

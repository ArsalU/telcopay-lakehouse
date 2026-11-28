"""
TelcoPay Lakehouse - Phase 1 Test Suite: Cryptographic Audit DMZ
=====================================================================
Verifies:
1. RFC 8785 JSON Canonicalization Scheme (JCS) deterministic serialization.
2. Monotonic SHA-256 hash chaining (`prev_event_hash` -> `event_hash`) anchored at `GENESIS_0000...`.
3. Ed25519 digital signature generation and verification.
4. PostgreSQL DMZ triggers blocking `UPDATE`, `DELETE`, `TRUNCATE`, and broken hash chains.
5. `scripts/verify_audit_chain.py` CLI verification pass.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from ledger.client import LedgerClient
from ledger.common.crypto_audit import (
    canonicalize_jcs,
    compute_event_hash,
    sign_event_hash,
    verify_audit_chain,
    verify_event_signature,
)
from ledger.config import GENESIS_PREV_HASH
from scripts.verify_audit_chain import main as verify_audit_chain_cli


@pytest.fixture(scope="module")
def ledger_client() -> LedgerClient:
    """Ensures `test_ledger_postgres` (:5436) has migrations 001-003 applied."""
    client = LedgerClient(use_test_db=True)
    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                DROP TABLE IF EXISTS security_audit_events CASCADE;
                DROP TABLE IF EXISTS postings CASCADE;
                DROP TABLE IF EXISTS journal_entries CASCADE;
                DROP TABLE IF EXISTS account_balances CASCADE;
                DROP TABLE IF EXISTS accounts CASCADE;
                """
            )
        )
    client.apply_migrations(max_migration_num=3)
    return client


def test_rfc8785_jcs_canonicalization_and_ed25519_signing() -> None:
    """Verifies deterministic key ordering and whitespace stripping under RFC 8785 JCS + Ed25519."""
    payload_a = {
        "z_key": "TelcoPay",
        "a_key": Decimal("25100.00"),
        "nested": {"b": 2, "a": 1},
    }
    payload_b = {
        "nested": {"a": 1, "b": 2},
        "a_key": Decimal("25100.00"),
        "z_key": "TelcoPay",
    }
    jcs_a = canonicalize_jcs(payload_a)
    jcs_b = canonicalize_jcs(payload_b)
    assert jcs_a == jcs_b
    assert jcs_a == '{"a_key":"25100.00","nested":{"a":1,"b":2},"z_key":"TelcoPay"}'

    ev_hash = compute_event_hash(GENESIS_PREV_HASH, "LEDGER_ENTRY_POSTED", "SYSTEM", jcs_a)
    sig_hex, pub_hex = sign_event_hash(ev_hash)
    assert len(ev_hash) == 64
    assert len(sig_hex) == 128
    assert len(pub_hex) == 64
    assert verify_event_signature(ev_hash, sig_hex, pub_hex) is True

    # Tampered event hash must fail Ed25519 signature check
    tampered_hash = "0" * 64
    assert verify_event_signature(tampered_hash, sig_hex, pub_hex) is False


def test_audit_dmz_hash_chain_and_tamper_triggers(ledger_client: LedgerClient) -> None:
    """Posts multiple entries, verifies full SHA-256 + Ed25519 chain, and tests DMZ tamper triggers."""
    suffix = uuid.uuid4().hex[:8]
    ledger_client.record_partner_topup(
        partner_code="PTR_ECOMM_01",
        bank_code="BNV",
        amount=Decimal("5000000.00"),
        idempotency_key=f"DMZ-TOPUP-{suffix}",
        effective_date="2026-06-01",
    )
    ledger_client.record_telco_sale_clearing(
        tx_id=f"DMZ-TX-{suffix}",
        organization_code="TELCOPAY",
        gross_sell_amount=Decimal("74000.00"),
        wholesale_cost_hpp=Decimal("69000.00"),
        idempotency_key=f"DMZ-SALE-{suffix}",
        effective_date="2026-06-01",
        partner_code="PTR_ECOMM_01",
    )

    with ledger_client.session_factory() as session:
        report = verify_audit_chain(session, raise_on_error=True)
    assert report.is_valid is True
    assert report.total_events >= 2
    assert report.genesis_hash == GENESIS_PREV_HASH

    # 1. Attempting to UPDATE security_audit_events must be blocked by trigger
    with pytest.raises(DBAPIError, match="AUDIT_DMZ_TAMPER_DETECTED"):
        with ledger_client.engine.begin() as conn:
            conn.execute(
                text("UPDATE security_audit_events SET payload_jcs = '{}' WHERE seq_no = 1")
            )

    # 2. Attempting to DELETE from security_audit_events must be blocked by trigger
    with pytest.raises(DBAPIError, match="AUDIT_DMZ_TAMPER_DETECTED"):
        with ledger_client.engine.begin() as conn:
            conn.execute(text("DELETE FROM security_audit_events WHERE seq_no = 1"))

    # 3. Attempting to TRUNCATE security_audit_events must be blocked by trigger
    with pytest.raises(DBAPIError, match="AUDIT_DMZ_TAMPER_DETECTED"):
        with ledger_client.engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE security_audit_events"))

    # 4. Attempting to INSERT an event with a forged prev_event_hash must be blocked by trigger
    with pytest.raises(DBAPIError, match="HASH_CHAIN_VIOLATION"):
        with ledger_client.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO security_audit_events (
                        event_type, actor, payload_jcs, prev_event_hash,
                        event_hash, ed25519_public_key, ed25519_signature
                    ) VALUES (
                        'FORGED_EVENT', 'ATTACKER', '{}', 'FORGED_PREV_HASH',
                        repeat('a', 64), repeat('b', 64), repeat('c', 128)
                    )
                    """
                )
            )

    # 5. Verify standalone CLI verifier returns 0
    exit_code = verify_audit_chain_cli(["--test-db", "--json"])
    assert exit_code == 0

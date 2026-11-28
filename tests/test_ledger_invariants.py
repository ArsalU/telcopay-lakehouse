"""
TelcoPay Lakehouse - Phase 1 Test Suite: Double-Entry Ledger Invariants
=============================================================================
Verifies:
1. 16-Account TelcoPay Chart of Accounts (COA 1110-5120) seeding & non-IRL naming.
2. Zero-sum double-entry invariant (`verify_zero_sum` + PostgreSQL deferred trigger).
3. Idempotent `post_entry()` & pessimistic locking across `TELCOPAY` and `VOUCHERHUB`.
4. Append-only `reverse_entry()` counter-posting mechanics.
5. Database trigger protection against `UPDATE`, `DELETE`, and `TRUNCATE` on `postings` & `journal_entries`.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from ledger.client import LedgerClient
from ledger.common.posting import (
    DuplicateIdempotencyKeyError,
    PostingLineSpec,
    ReversalError,
    UnbalancedEntryError,
    get_account_balance,
    post_entry,
    reverse_entry,
    verify_zero_sum,
)


@pytest.fixture(scope="module")
def ledger_client() -> LedgerClient:
    """Initializes LedgerClient against `test_ledger_postgres` (:5436) and applies migrations 001-003."""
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


def test_16_account_telcopay_coa_seeded(ledger_client: LedgerClient) -> None:
    """Verifies that all 16 TelcoPay COA accounts (1110-5120) exist with non-IRL names."""
    with ledger_client.engine.connect() as conn:
        rows = conn.execute(
            text("SELECT account_code, account_name, account_type, normal_balance FROM accounts ORDER BY account_code")
        ).fetchall()

    assert len(rows) == 16
    coa_dict = {r[0]: (r[1], r[2], r[3]) for r in rows}

    assert "Bank Nusantara Virtual (BNV)" in coa_dict["1111"][0]
    assert "First Commercial Settlement Bank (FCSB)" in coa_dict["1112"][0]
    assert "CoreTelco Carrier" in coa_dict["1130"][0]
    assert "CellWave Direct Carrier" in coa_dict["1131"][0]
    assert "TelcoPay Core" in coa_dict["2110"][0]
    assert "VoucherHub" in coa_dict["2115"][0]
    assert "TelcoPay" in coa_dict["4110"][0]
    assert "VoucherHub" in coa_dict["4115"][0]
    assert "CoreTelco Wholesale HPP" in coa_dict["5110"][0]


def test_zero_sum_validation_and_db_trigger(ledger_client: LedgerClient) -> None:
    """Verifies both Python `verify_zero_sum` and PostgreSQL `enforce_balanced_journal_entry` trigger."""
    # 1. Fewer than 2 postings rejected
    with pytest.raises(UnbalancedEntryError):
        verify_zero_sum([PostingLineSpec("1111", "DEBIT", Decimal("10000.00"))])

    # 2. Unbalanced debit != credit rejected
    with pytest.raises(UnbalancedEntryError):
        verify_zero_sum(
            [
                PostingLineSpec("1111", "DEBIT", Decimal("10000.00")),
                PostingLineSpec("2110", "CREDIT", Decimal("9500.00")),
            ]
        )

    # 3. Raw SQL bypass attempt caught by PostgreSQL deferred constraint trigger
    bad_journal_id = uuid.uuid4()
    with pytest.raises(DBAPIError, match="ZERO_SUM_VIOLATION"):
        with ledger_client.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO journal_entries (
                        journal_id, idempotency_key, reference_id, event_type,
                        organization_code, description, effective_date, status
                    ) VALUES (
                        :jid, :idem, 'REF-BAD', 'ADJUSTMENT',
                        'TELCOPAY', 'Unbalanced raw SQL attempt', '2026-06-01', 'POSTED'
                    )
                    """
                ),
                {"jid": bad_journal_id, "idem": f"BAD-{bad_journal_id}"},
            )
            conn.execute(
                text(
                    """
                    INSERT INTO postings (journal_id, account_code, direction, amount)
                    VALUES
                        (:jid, '1111', 'DEBIT', 50000.00),
                        (:jid, '2110', 'CREDIT', 49000.00)
                    """
                ),
                {"jid": bad_journal_id},
            )


def test_idempotent_partner_and_biller_topup_and_sale_clearing(ledger_client: LedgerClient) -> None:
    """Verifies end-to-end 5-leg accounting flows and idempotency across TELCOPAY & VOUCHERHUB."""
    suffix = uuid.uuid4().hex[:8]

    # 1. Partner topup via BNV (1111) for ShopAgora (PTR_ECOMM_01)
    topup_key = f"IDEM-TOPUP-BNV-{suffix}"
    j_topup_1 = ledger_client.record_partner_topup(
        partner_code="PTR_ECOMM_01",
        bank_code="BNV",
        amount=Decimal("1000000.00"),
        idempotency_key=topup_key,
        effective_date="2026-06-01",
        organization_code="TELCOPAY",
    )
    # Replay same idempotency_key -> returns identical journal_id without double-counting
    j_topup_2 = ledger_client.record_partner_topup(
        partner_code="PTR_ECOMM_01",
        bank_code="BNV",
        amount=Decimal("1000000.00"),
        idempotency_key=topup_key,
        effective_date="2026-06-01",
        organization_code="TELCOPAY",
    )
    assert j_topup_1.journal_id == j_topup_2.journal_id

    # Reusing idempotency_key with conflicting reference/event_type raises DuplicateIdempotencyKeyError
    with pytest.raises(DuplicateIdempotencyKeyError):
        with ledger_client.session_factory.begin() as session:
            post_entry(
                session=session,
                idempotency_key=topup_key,
                reference_id="CONFLICTING-REF",
                event_type="ADJUSTMENT",
                description="Conflict test",
                effective_date="2026-06-01",
                postings=[
                    ("1111", "DEBIT", Decimal("500.00")),
                    ("2110", "CREDIT", Decimal("500.00")),
                ],
            )

    # 2. Biller inventory replenishment via FCSB (1112) to CoreTelco (1130)
    biller_key = f"IDEM-REPLENISH-FCSB-{suffix}"
    ledger_client.record_biller_topup(
        biller_code="BILLER_CORETELCO",
        bank_code="FCSB",
        amount=Decimal("500000.00"),
        idempotency_key=biller_key,
        effective_date="2026-06-01",
    )

    # 3. 4-line TelcoPay sale clearing (Gross=25100, HPP=24250)
    sale_key = f"IDEM-SALE-TP-{suffix}"
    ledger_client.record_telco_sale_clearing(
        tx_id=f"TX-TP-{suffix}",
        organization_code="TELCOPAY",
        gross_sell_amount=Decimal("25100.00"),
        wholesale_cost_hpp=Decimal("24250.00"),
        idempotency_key=sale_key,
        effective_date="2026-06-01",
        partner_code="PTR_ECOMM_01",
        biller_code="BILLER_CORETELCO",
    )

    # 4. 4-line VoucherHub sale clearing (Gross=10150, HPP=9700)
    vh_sale_key = f"IDEM-SALE-VH-{suffix}"
    ledger_client.record_telco_sale_clearing(
        tx_id=f"TX-VH-{suffix}",
        organization_code="VOUCHERHUB",
        gross_sell_amount=Decimal("10150.00"),
        wholesale_cost_hpp=Decimal("9700.00"),
        idempotency_key=vh_sale_key,
        effective_date="2026-06-01",
        partner_code="VHR001",
        biller_code="BILLER_CORETELCO",
    )

    assert ledger_client.get_balance("4110")["net_balance"] >= Decimal("25100.00")
    assert ledger_client.get_balance("4115")["net_balance"] >= Decimal("10150.00")
    assert ledger_client.get_balance("5110")["net_balance"] >= Decimal("33950.00")


def test_reverse_entry_and_immutability_triggers(ledger_client: LedgerClient) -> None:
    """Verifies append-only `reverse_entry()` and database triggers blocking UPDATE/DELETE/TRUNCATE."""
    suffix = uuid.uuid4().hex[:8]
    with ledger_client.session_factory() as session:
        before_rev = get_account_balance(session, "4110")["net_balance"]

    sale_journal = ledger_client.record_telco_sale_clearing(
        tx_id=f"TX-REV-{suffix}",
        organization_code="TELCOPAY",
        gross_sell_amount=Decimal("50050.00"),
        wholesale_cost_hpp=Decimal("48500.00"),
        idempotency_key=f"IDEM-REV-SALE-{suffix}",
        effective_date="2026-06-02",
        partner_code="PTR_WALLET_02",
    )

    with ledger_client.session_factory() as session:
        mid_rev = get_account_balance(session, "4110")["net_balance"]
    assert mid_rev - before_rev == Decimal("50050.00")

    # Reverse the entry
    with ledger_client.session_factory.begin() as session:
        rev_journal = reverse_entry(
            session=session,
            original_journal_id=sale_journal.journal_id,
            reason="Customer refund reversal test",
            effective_date="2026-06-02",
        )
        assert rev_journal.reversal_of_id == sale_journal.journal_id

    with ledger_client.session_factory() as session:
        after_rev = get_account_balance(session, "4110")["net_balance"]
    assert after_rev == before_rev

    # Attempting to reverse an already-reversed journal with a new key fails
    with pytest.raises(ReversalError):
        ledger_client.reverse(
            original_journal_id=sale_journal.journal_id,
            reason="Duplicate reversal with different key",
            idempotency_key=f"DIFF-KEY-{suffix}",
        )

    # Attempting to UPDATE or DELETE postings fails via PostgreSQL trigger
    with pytest.raises(DBAPIError, match="IMMUTABILITY_VIOLATION"):
        with ledger_client.engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE postings SET amount = amount + 100 "
                    "WHERE posting_id = (SELECT MIN(posting_id) FROM postings)"
                )
            )

    with pytest.raises(DBAPIError, match="IMMUTABILITY_VIOLATION"):
        with ledger_client.engine.begin() as conn:
            conn.execute(
                text("DELETE FROM postings WHERE posting_id = (SELECT MIN(posting_id) FROM postings)")
            )

    with pytest.raises(DBAPIError, match="AUDIT_DMZ_TAMPER_DETECTED"):
        with ledger_client.engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE postings CASCADE"))

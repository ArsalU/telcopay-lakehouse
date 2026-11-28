"""
TelcoPay Lakehouse - High-Level Financial Ledger SDK (`LedgerClient`)
==========================================================================
Provides domain-specific double-entry posting methods for the 5-Leg Clearing House:
1. `record_partner_topup`: DEBIT Cash in Bank (1111 BNV / 1112 FCSB), CREDIT Partner Wallet Liability (2110 TelcoPay / 2115 VoucherHub)
2. `record_biller_topup`: DEBIT Prepaid Inventory Deposit (1130 CoreTelco / 1131 CellWave), CREDIT Cash in Bank (1111 BNV / 1112 FCSB)
3. `record_telco_sale_clearing`: 4-Line Compound Clearing Entry:
   - Line 1: DEBIT Partner/Reseller Wallet Liability (2110 TelcoPay / 2115 VoucherHub) = gross_sell_amount
   - Line 2: CREDIT Gross Distribution Revenue (4110 TelcoPay / 4115 VoucherHub) = gross_sell_amount
   - Line 3: DEBIT Cost of Goods Sold - Wholesale HPP (5110) = wholesale_cost_hpp
   - Line 4: CREDIT Prepaid Inventory Deposit (1130 CoreTelco / 1131 CellWave) = wholesale_cost_hpp
"""

from __future__ import annotations

import datetime
import json
import uuid
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from typing import Any

from psycopg2.extras import execute_batch, execute_values
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from ledger.common.crypto_audit import (
    AUDIT_CHAIN_ADVISORY_LOCK_ID,
    AuditChainVerificationReport,
    canonicalize_jcs,
    compute_event_hash,
    get_ed25519_keypair,
    verify_audit_chain,
)
from ledger.common.posting import (
    PostingLineSpec,
    _lock_accounts_deterministic,
    get_account_balance,
    post_entry,
    reverse_entry,
)
from ledger.config import GENESIS_PREV_HASH, get_engine, get_session_factory
from ledger.models.models import JournalEntry

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

BANK_COA_MAP = {
    "BNV": "1111",   # Cash in Bank - Bank Nusantara Virtual (BNV)
    "FCSB": "1112",  # Cash in Bank - First Commercial Settlement Bank (FCSB)
}

BILLER_COA_MAP = {
    "BILLER_CORETELCO": "1130",  # Prepaid Inventory Deposit - CoreTelco Carrier
    "BILLER_CELLWAVE": "1131",   # Prepaid Inventory Deposit - CellWave Direct Carrier
}

ORG_LIABILITY_COA_MAP = {
    "TELCOPAY": "2110",    # Partner Prepaid Wallet Liability - TelcoPay Core
    "VOUCHERHUB": "2115",  # Reseller Server Deposit Liability - VoucherHub
}

ORG_REVENUE_COA_MAP = {
    "TELCOPAY": "4110",    # Gross Telecom Distribution Revenue - TelcoPay
    "VOUCHERHUB": "4115",  # Gross Reseller Distribution Revenue - VoucherHub
}


class LedgerClient:
    """High-level SDK for interacting with the TelcoPay Double-Entry Ledger & Audit DMZ."""

    def __init__(self, db_url: str | None = None, use_test_db: bool = False) -> None:
        self.engine: Engine = get_engine(db_url=db_url, use_test_db=use_test_db)
        self.session_factory: sessionmaker[Session] = get_session_factory(
            db_url=db_url, use_test_db=use_test_db
        )

    def apply_migrations(self, max_migration_num: int = 6) -> list[str]:
        """Applies SQL migrations 001..00N in order against the target PostgreSQL database."""
        applied: list[str] = []
        sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
        with self.engine.begin() as conn:
            for sql_file in sql_files:
                prefix = sql_file.name.split("_", 1)[0]
                if prefix.isdigit() and int(prefix) <= max_migration_num:
                    sql_text = sql_file.read_text(encoding="utf-8")
                    conn.execute(text(sql_text))
                    applied.append(sql_file.name)
        return applied

    def record_partner_topup(
        self,
        partner_code: str,
        bank_code: str,
        amount: Decimal | int | float | str,
        idempotency_key: str,
        effective_date: datetime.date | str,
        organization_code: str = "TELCOPAY",
        reference_id: str | None = None,
        session: Session | None = None,
    ) -> JournalEntry:
        """
        Records a partner or reseller prepaid deposit wire (`PARTNER_TOPUP`):
        - DEBIT `1111` (`BNV`) or `1112` (`FCSB`)
        - CREDIT `2110` (`TELCOPAY`) or `2115` (`VOUCHERHUB`)
        """
        bank_key = bank_code.strip().upper()
        if bank_key not in BANK_COA_MAP:
            raise ValueError(f"Unsupported bank_code {bank_code!r}; expected one of {list(BANK_COA_MAP)}")

        org_key = organization_code.strip().upper()
        if org_key not in ORG_LIABILITY_COA_MAP:
            raise ValueError(
                f"Unsupported organization_code {organization_code!r}; expected one of {list(ORG_LIABILITY_COA_MAP)}"
            )

        bank_coa = BANK_COA_MAP[bank_key]
        liability_coa = ORG_LIABILITY_COA_MAP[org_key]
        amt = Decimal(str(amount))
        ref_id = reference_id or f"TOPUP-{bank_key}-{partner_code}-{idempotency_key}"

        def _do_post(sess: Session) -> JournalEntry:
            return post_entry(
                session=sess,
                idempotency_key=idempotency_key,
                reference_id=ref_id,
                event_type="PARTNER_TOPUP",
                organization_code=org_key,
                partner_code=partner_code,
                description=f"Partner prepaid wallet top-up via {bank_key} for {partner_code}",
                effective_date=effective_date,
                postings=[
                    PostingLineSpec(
                        account_code=bank_coa,
                        direction="DEBIT",
                        amount=amt,
                        line_memo=f"{bank_key} credit wire from {partner_code}",
                    ),
                    PostingLineSpec(
                        account_code=liability_coa,
                        direction="CREDIT",
                        amount=amt,
                        line_memo=f"Wallet liability credit for {partner_code}",
                    ),
                ],
                metadata={"bank_code": bank_key, "partner_code": partner_code},
            )

        if session is not None:
            return _do_post(session)
        with self.session_factory.begin() as owned_session:
            return _do_post(owned_session)

    def record_biller_topup(
        self,
        biller_code: str,
        bank_code: str,
        amount: Decimal | int | float | str,
        idempotency_key: str,
        effective_date: datetime.date | str,
        reference_id: str | None = None,
        session: Session | None = None,
    ) -> JournalEntry:
        """
        Records an upstream carrier prepaid inventory replenishment wire (`BILLER_REPLENISH`):
        - DEBIT `1130` (`BILLER_CORETELCO`) or `1131` (`BILLER_CELLWAVE`)
        - CREDIT `1111` (`BNV`) or `1112` (`FCSB`)
        """
        biller_key = biller_code.strip().upper()
        if biller_key not in BILLER_COA_MAP:
            raise ValueError(f"Unsupported biller_code {biller_code!r}; expected one of {list(BILLER_COA_MAP)}")

        bank_key = bank_code.strip().upper()
        if bank_key not in BANK_COA_MAP:
            raise ValueError(f"Unsupported bank_code {bank_code!r}; expected one of {list(BANK_COA_MAP)}")

        biller_coa = BILLER_COA_MAP[biller_key]
        bank_coa = BANK_COA_MAP[bank_key]
        amt = Decimal(str(amount))
        ref_id = reference_id or f"REPLENISH-{biller_key}-{bank_key}-{idempotency_key}"

        def _do_post(sess: Session) -> JournalEntry:
            return post_entry(
                session=sess,
                idempotency_key=idempotency_key,
                reference_id=ref_id,
                event_type="BILLER_REPLENISH",
                organization_code="TELCOPAY",
                partner_code=biller_key,
                description=f"Prepaid inventory deposit replenishment to {biller_key} via {bank_key}",
                effective_date=effective_date,
                postings=[
                    PostingLineSpec(
                        account_code=biller_coa,
                        direction="DEBIT",
                        amount=amt,
                        line_memo=f"Inventory deposit addition at {biller_key}",
                    ),
                    PostingLineSpec(
                        account_code=bank_coa,
                        direction="CREDIT",
                        amount=amt,
                        line_memo=f"Outgoing settlement wire from {bank_key}",
                    ),
                ],
                metadata={"biller_code": biller_key, "bank_code": bank_key},
            )

        if session is not None:
            return _do_post(session)
        with self.session_factory.begin() as owned_session:
            return _do_post(owned_session)

    def record_telco_sale_clearing(
        self,
        tx_id: str,
        organization_code: str,
        gross_sell_amount: Decimal | int | float | str,
        wholesale_cost_hpp: Decimal | int | float | str,
        idempotency_key: str,
        effective_date: datetime.date | str,
        partner_code: str | None = None,
        biller_code: str = "BILLER_CORETELCO",
        session: Session | None = None,
    ) -> JournalEntry:
        """
        Records a 4-line compound telecom distribution sale & wholesale COGS clearing entry (`TELCO_SALE_CLEARING`):
        - DEBIT `2110` (`TELCOPAY`) or `2115` (`VOUCHERHUB`) = `gross_sell_amount`
        - CREDIT `4110` (`TELCOPAY`) or `4115` (`VOUCHERHUB`) = `gross_sell_amount`
        - DEBIT `5110` (`COGS Wholesale HPP`) = `wholesale_cost_hpp`
        - CREDIT `1130` (`BILLER_CORETELCO`) or `1131` (`BILLER_CELLWAVE`) = `wholesale_cost_hpp`
        """
        org_key = organization_code.strip().upper()
        if org_key not in ORG_LIABILITY_COA_MAP:
            raise ValueError(
                f"Unsupported organization_code {organization_code!r}; expected one of {list(ORG_LIABILITY_COA_MAP)}"
            )

        biller_key = biller_code.strip().upper()
        biller_coa = BILLER_COA_MAP.get(biller_key, "1130")
        liability_coa = ORG_LIABILITY_COA_MAP[org_key]
        revenue_coa = ORG_REVENUE_COA_MAP[org_key]

        sell_amt = Decimal(str(gross_sell_amount))
        hpp_amt = Decimal(str(wholesale_cost_hpp))

        def _do_post(sess: Session) -> JournalEntry:
            return post_entry(
                session=sess,
                idempotency_key=idempotency_key,
                reference_id=tx_id,
                event_type="TELCO_SALE_CLEARING",
                organization_code=org_key,
                partner_code=partner_code,
                description=f"Telco sale & wholesale COGS clearing for {tx_id} ({org_key})",
                effective_date=effective_date,
                postings=[
                    PostingLineSpec(
                        account_code=liability_coa,
                        direction="DEBIT",
                        amount=sell_amt,
                        line_memo=f"Wallet deduction for {tx_id}",
                    ),
                    PostingLineSpec(
                        account_code=revenue_coa,
                        direction="CREDIT",
                        amount=sell_amt,
                        line_memo=f"Gross telecom revenue recognition for {tx_id}",
                    ),
                    PostingLineSpec(
                        account_code="5110",
                        direction="DEBIT",
                        amount=hpp_amt,
                        line_memo=f"Wholesale HPP COGS recognition for {tx_id}",
                    ),
                    PostingLineSpec(
                        account_code=biller_coa,
                        direction="CREDIT",
                        amount=hpp_amt,
                        line_memo=f"Prepaid inventory deduction at {biller_key} for {tx_id}",
                    ),
                ],
                metadata={
                    "tx_id": tx_id,
                    "biller_code": biller_key,
                    "gross_sell_idr": f"{sell_amt:.2f}",
                    "wholesale_hpp_idr": f"{hpp_amt:.2f}",
                },
            )

        if session is not None:
            return _do_post(session)
        with self.session_factory.begin() as owned_session:
            return _do_post(owned_session)

    def record_telco_sale_clearing_batch(
        self,
        items: list[dict[str, Any]],
        session: Session | None = None,
    ) -> list[uuid.UUID]:
        """
        High-throughput batch version of `record_telco_sale_clearing` for multi-day backfills
        and stress tests (5k-100k+ rows/day). Preserves 100% of PostgreSQL zero-sum triggers,
        account balance updates, and RFC 8785 JCS + SHA-256 + Ed25519 hash chain continuity
        while reducing TCP round-trips by >99%.
        """
        if not items:
            return []

        def _do_batch(sess: Session) -> list[uuid.UUID]:
            sess.execute(text(f"SELECT pg_advisory_xact_lock({AUDIT_CHAIN_ADVISORY_LOCK_ID})"))

            touched_accounts: set[str] = {"5110"}
            for it in items:
                org_k = str(it["organization_code"]).strip().upper()
                biller_k = str(it.get("biller_code", "BILLER_CORETELCO")).strip().upper()
                touched_accounts.add(ORG_LIABILITY_COA_MAP[org_k])
                touched_accounts.add(ORG_REVENUE_COA_MAP[org_k])
                touched_accounts.add(BILLER_COA_MAP.get(biller_k, "1130"))

            locked_balances = _lock_accounts_deterministic(sess, sorted(touched_accounts))

            last_row = sess.execute(
                text("SELECT event_hash FROM security_audit_events ORDER BY seq_no DESC LIMIT 1")
            ).fetchone()
            prev_hash = str(last_row[0]) if last_row is not None else GENESIS_PREV_HASH
            priv_key, pub_hex = get_ed25519_keypair()

            journal_tuples: list[tuple[Any, ...]] = []
            posting_tuples: list[tuple[Any, ...]] = []
            audit_tuples: list[tuple[Any, ...]] = []
            journal_ids: list[uuid.UUID] = []

            debit_deltas: dict[str, Decimal] = defaultdict(lambda: Decimal("0.00"))
            credit_deltas: dict[str, Decimal] = defaultdict(lambda: Decimal("0.00"))
            version_increments: dict[str, int] = defaultdict(int)

            for it in items:
                tx_id = str(it["tx_id"])
                org_key = str(it["organization_code"]).strip().upper()
                biller_key = str(it.get("biller_code", "BILLER_CORETELCO")).strip().upper()
                partner_code = str(it.get("partner_code") or "")
                idem_key = str(it["idempotency_key"])
                eff_date = (
                    datetime.date.fromisoformat(it["effective_date"])
                    if isinstance(it["effective_date"], str)
                    else it["effective_date"]
                )
                sell_amt = Decimal(str(it["gross_sell_amount"])).quantize(Decimal("0.01"))
                hpp_amt = Decimal(str(it["wholesale_cost_hpp"])).quantize(Decimal("0.01"))

                liability_coa = ORG_LIABILITY_COA_MAP[org_key]
                revenue_coa = ORG_REVENUE_COA_MAP[org_key]
                biller_coa = BILLER_COA_MAP.get(biller_key, "1130")

                j_id = uuid.uuid4()
                journal_ids.append(j_id)

                meta_json = json.dumps(
                    {
                        "tx_id": tx_id,
                        "biller_code": biller_key,
                        "gross_sell_idr": f"{sell_amt:.2f}",
                        "wholesale_hpp_idr": f"{hpp_amt:.2f}",
                    }
                )
                journal_tuples.append(
                    (
                        str(j_id),
                        idem_key,
                        tx_id,
                        "TELCO_SALE_CLEARING",
                        org_key,
                        partner_code,
                        f"Telco sale & wholesale COGS clearing for {tx_id} ({org_key})",
                        eff_date,
                        "POSTED",
                        meta_json,
                    )
                )

                lines = [
                    (liability_coa, "DEBIT", sell_amt, f"Wallet deduction for {tx_id}"),
                    (revenue_coa, "CREDIT", sell_amt, f"Gross telecom revenue recognition for {tx_id}"),
                    ("5110", "DEBIT", hpp_amt, f"Wholesale HPP COGS recognition for {tx_id}"),
                    (biller_coa, "CREDIT", hpp_amt, f"Prepaid inventory deduction at {biller_key} for {tx_id}"),
                ]
                for acct_code, direction, amt, memo in lines:
                    posting_tuples.append((str(j_id), acct_code, direction, amt, "IDR", memo))
                    if direction == "DEBIT":
                        debit_deltas[acct_code] += amt
                    else:
                        credit_deltas[acct_code] += amt
                    version_increments[acct_code] += 1

                total_debit = sell_amt + hpp_amt
                payload = {
                    "effective_date": eff_date.isoformat(),
                    "event_type": "TELCO_SALE_CLEARING",
                    "idempotency_key": idem_key,
                    "journal_id": str(j_id),
                    "organization_code": org_key,
                    "partner_code": partner_code,
                    "postings": [
                        {
                            "account_code": acct_code,
                            "amount": f"{amt:.2f}",
                            "direction": direction,
                        }
                        for acct_code, direction, amt, _ in lines
                    ],
                    "reference_id": tx_id,
                    "total_debit_idr": f"{total_debit:.2f}",
                }
                payload_jcs = canonicalize_jcs(payload)
                ev_hash = compute_event_hash(
                    prev_event_hash=prev_hash,
                    event_type="LEDGER_ENTRY_POSTED",
                    actor="SYSTEM",
                    payload_jcs=payload_jcs,
                )
                sig_hex = priv_key.sign(ev_hash.encode("utf-8")).hex()
                audit_tuples.append(
                    (
                        str(uuid.uuid4()),
                        "LEDGER_ENTRY_POSTED",
                        "SYSTEM",
                        str(j_id),
                        payload_jcs,
                        prev_hash,
                        ev_hash,
                        pub_hex,
                        sig_hex,
                    )
                )
                prev_hash = ev_hash

            raw_conn = sess.connection().connection
            with raw_conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO public.journal_entries (
                        journal_id, idempotency_key, reference_id, event_type,
                        organization_code, partner_code, description,
                        effective_date, status, metadata_json
                    ) VALUES %s
                    """,
                    journal_tuples,
                    page_size=2000,
                )
                execute_values(
                    cur,
                    """
                    INSERT INTO public.postings (
                        journal_id, account_code, direction, amount, currency, line_memo
                    ) VALUES %s
                    """,
                    posting_tuples,
                    page_size=4000,
                )
                execute_batch(
                    cur,
                    """
                    INSERT INTO public.security_audit_events (
                        event_id, event_type, actor, journal_id, payload_jcs,
                        prev_event_hash, event_hash, ed25519_public_key, ed25519_signature
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    audit_tuples,
                    page_size=500,
                )

            now_utc = datetime.datetime.now(datetime.UTC)
            acct_normals = {
                r[0]: r[1]
                for r in sess.execute(
                    text("SELECT account_code, normal_balance FROM public.accounts")
                ).fetchall()
            }
            for code, bal in locked_balances.items():
                d_add = debit_deltas[code]
                c_add = credit_deltas[code]
                v_inc = version_increments[code]
                if v_inc > 0:
                    bal.debit_total = Decimal(str(bal.debit_total)) + d_add
                    bal.credit_total = Decimal(str(bal.credit_total)) + c_add
                    if acct_normals.get(code) == "DEBIT":
                        bal.net_balance = bal.debit_total - bal.credit_total
                    else:
                        bal.net_balance = bal.credit_total - bal.debit_total
                    bal.version = int(bal.version) + v_inc
                    bal.updated_at = now_utc

            sess.flush()
            return journal_ids

        if session is not None:
            return _do_batch(session)
        with self.session_factory.begin() as owned_session:
            return _do_batch(owned_session)

    def reverse(
        self,
        original_journal_id: uuid.UUID | str,
        reason: str,
        effective_date: datetime.date | str | None = None,
        idempotency_key: str | None = None,
    ) -> JournalEntry:
        """Reverses a previously posted journal entry via append-only counter-postings."""
        with self.session_factory.begin() as session:
            return reverse_entry(
                session=session,
                original_journal_id=original_journal_id,
                reason=reason,
                effective_date=effective_date,
                idempotency_key=idempotency_key,
            )

    def get_balance(self, account_code: str) -> dict[str, Any]:
        """Returns the current balance snapshot for a COA account."""
        with self.session_factory() as session:
            return get_account_balance(session, account_code)

    def verify_audit_dmz(
        self,
        raise_on_error: bool = False,
        trusted_pubkeys: list[str] | set[str] | None = None,
    ) -> AuditChainVerificationReport:
        """Verifies the entire cryptographic audit chain in `security_audit_events`."""
        with self.session_factory() as session:
            return verify_audit_chain(session, raise_on_error=raise_on_error, trusted_pubkeys=trusted_pubkeys)

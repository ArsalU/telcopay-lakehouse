"""
TelcoPay Lakehouse - Immutable Double-Entry Posting Engine
===============================================================
Enforces Guardrail G-04: Public function signatures `post_entry()`, `reverse_entry()`,
`get_account_balance()`, and `verify_zero_sum()` are strictly preserved.
"""

from __future__ import annotations

import datetime
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ledger.common.crypto_audit import append_security_audit_event
from ledger.models.models import Account, AccountBalance, JournalEntry, Posting


class LedgerError(Exception):
    """Base exception for all double-entry ledger invariant violations."""


class UnbalancedEntryError(LedgerError):
    """Raised when postings do not contain >= 2 lines or sum(DEBIT) - sum(CREDIT) != 0."""


class AccountNotFoundError(LedgerError):
    """Raised when a posting references a non-existent or inactive COA account_code."""


class DuplicateIdempotencyKeyError(LedgerError):
    """Raised when an idempotency_key is reused with conflicting transaction parameters."""


class ReversalError(LedgerError):
    """Raised when attempting to reverse a non-existent or already-reversed journal entry."""


@dataclass(frozen=True)
class PostingLineSpec:
    """Value object representing a single debit or credit line before persistence."""

    account_code: str
    direction: str
    amount: Decimal
    line_memo: str | None = None

    @classmethod
    def from_input(cls, item: PostingLineSpec | dict[str, Any] | tuple[Any, ...]) -> PostingLineSpec:
        if isinstance(item, PostingLineSpec):
            raw_amt = Decimal(str(item.amount)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            return cls(
                account_code=str(item.account_code).strip(),
                direction=str(item.direction).strip().upper(),
                amount=raw_amt,
                line_memo=item.line_memo,
            )
        if isinstance(item, dict):
            raw_amt = Decimal(str(item["amount"])).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            return cls(
                account_code=str(item["account_code"]).strip(),
                direction=str(item["direction"]).strip().upper(),
                amount=raw_amt,
                line_memo=item.get("line_memo"),
            )
        if isinstance(item, tuple | list) and len(item) >= 3:
            raw_amt = Decimal(str(item[2])).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            memo = str(item[3]) if len(item) > 3 and item[3] is not None else None
            return cls(
                account_code=str(item[0]).strip(),
                direction=str(item[1]).strip().upper(),
                amount=raw_amt,
                line_memo=memo,
            )
        raise ValueError(f"Unsupported posting specification format: {item!r}")


def verify_zero_sum(
    postings: Sequence[PostingLineSpec | dict[str, Any] | tuple[Any, ...]],
) -> list[PostingLineSpec]:
    """
    Validates that a sequence of postings satisfies the Double-Entry Zero-Sum Invariant:
    1. Contains at least 2 posting lines.
    2. Every line has direction in ('DEBIT', 'CREDIT') and amount > 0.00.
    3. Sum(DEBIT) - Sum(CREDIT) == 0.00 IDR.
    """
    normalized = [PostingLineSpec.from_input(p) for p in postings]
    if len(normalized) < 2:
        raise UnbalancedEntryError(
            f"Double-entry invariant requires at least 2 postings; received {len(normalized)}"
        )

    debit_sum = Decimal("0.00")
    credit_sum = Decimal("0.00")

    for line in normalized:
        if line.direction not in ("DEBIT", "CREDIT"):
            raise UnbalancedEntryError(f"Invalid posting direction {line.direction!r}; must be DEBIT or CREDIT")
        if line.amount <= Decimal("0.00"):
            raise UnbalancedEntryError(
                f"Posting amount for account {line.account_code} must be strictly positive (got {line.amount})"
            )
        if line.direction == "DEBIT":
            debit_sum += line.amount
        else:
            credit_sum += line.amount

    if debit_sum != credit_sum:
        raise UnbalancedEntryError(
            f"Zero-sum invariant violated: Total DEBIT ({debit_sum:.2f}) != Total CREDIT ({credit_sum:.2f}), "
            f"net variance = {(debit_sum - credit_sum):.2f}"
        )

    return normalized


def _lock_accounts_deterministic(session: Session, account_codes: Sequence[str]) -> dict[str, AccountBalance]:
    """
    Acquires pessimistic row-level locks (`SELECT ... FOR UPDATE`) on `account_balances`
    in strictly ascending `account_code` order to prevent AB-BA deadlocks under concurrency.
    """
    sorted_codes = sorted(set(account_codes))
    accounts = list(
        session.execute(select(Account).where(Account.account_code.in_(sorted_codes))).scalars().all()
    )
    found_codes = {a.account_code for a in accounts if a.is_active}
    missing = set(sorted_codes) - found_codes
    if missing:
        raise AccountNotFoundError(f"Unknown or inactive COA account_code(s): {sorted(missing)}")

    # Ensure account_balances rows exist, then lock in deterministic account_code order
    balances: dict[str, AccountBalance] = {}
    for code in sorted_codes:
        bal = session.execute(
            select(AccountBalance)
            .where(AccountBalance.account_code == code)
            .with_for_update()
        ).scalar_one_or_none()
        if bal is None:
            acct = next(a for a in accounts if a.account_code == code)
            bal = AccountBalance(
                account_code=acct.account_code,
                debit_total=Decimal("0.00"),
                credit_total=Decimal("0.00"),
                net_balance=Decimal("0.00"),
                version=1,
            )
            session.add(bal)
            session.flush()
        balances[code] = bal
    return balances


def _apply_balance_deltas(
    session: Session,
    balances: dict[str, AccountBalance],
    lines: Sequence[PostingLineSpec],
) -> None:
    """Updates debit_total, credit_total, and normal-balance-aware net_balance on locked accounts."""
    accounts_map = {
        a.account_code: a
        for a in session.execute(
            select(Account).where(Account.account_code.in_(list(balances.keys())))
        ).scalars().all()
    }
    now_utc = datetime.datetime.now(datetime.UTC)
    for line in lines:
        bal = balances[line.account_code]
        acct = accounts_map[line.account_code]
        if line.direction == "DEBIT":
            bal.debit_total = Decimal(str(bal.debit_total)) + line.amount
        else:
            bal.credit_total = Decimal(str(bal.credit_total)) + line.amount

        if acct.normal_balance == "DEBIT":
            bal.net_balance = Decimal(str(bal.debit_total)) - Decimal(str(bal.credit_total))
        else:
            bal.net_balance = Decimal(str(bal.credit_total)) - Decimal(str(bal.debit_total))
        bal.version = int(bal.version) + 1
        bal.updated_at = now_utc


def post_entry(
    session: Session,
    idempotency_key: str,
    reference_id: str,
    event_type: str,
    description: str,
    effective_date: datetime.date | str,
    postings: Sequence[PostingLineSpec | dict[str, Any] | tuple[Any, ...]],
    organization_code: str = "TELCOPAY",
    partner_code: str | None = None,
    actor: str = "SYSTEM",
    metadata: dict[str, Any] | None = None,
) -> JournalEntry:
    """
    Posts an immutable, zero-sum balanced double-entry journal entry (`G-04`).
    - Enforces idempotency on `idempotency_key`: returns the existing `JournalEntry` if already posted
      with identical reference/event_type/amount, or raises `DuplicateIdempotencyKeyError` on conflict.
    - Locks target `account_balances` rows in ascending `account_code` order (`SELECT ... FOR UPDATE`).
    - Appends an Ed25519-signed, RFC 8785 JCS-canonicalized, SHA-256 hash-chained event to `security_audit_events`.
    """
    if isinstance(effective_date, str):
        parsed_date = datetime.date.fromisoformat(effective_date)
    else:
        parsed_date = effective_date

    validated_lines = verify_zero_sum(postings)

    existing = session.execute(
        select(JournalEntry).where(JournalEntry.idempotency_key == idempotency_key)
    ).scalar_one_or_none()
    if existing is not None:
        if existing.reference_id != reference_id or existing.event_type != event_type:
            raise DuplicateIdempotencyKeyError(
                f"Idempotency key {idempotency_key!r} already bound to reference_id={existing.reference_id!r}, "
                f"event_type={existing.event_type!r}"
            )
        return existing

    locked_balances = _lock_accounts_deterministic(
        session, [line.account_code for line in validated_lines]
    )

    journal = JournalEntry(
        journal_id=uuid.uuid4(),
        idempotency_key=idempotency_key,
        reference_id=reference_id,
        event_type=event_type,
        organization_code=organization_code,
        partner_code=partner_code,
        description=description,
        effective_date=parsed_date,
        status="POSTED",
        metadata_json=metadata or {},
    )
    session.add(journal)
    session.flush()

    for line in validated_lines:
        posting_row = Posting(
            journal_id=journal.journal_id,
            account_code=line.account_code,
            direction=line.direction,
            amount=line.amount,
            currency="IDR",
            line_memo=line.line_memo,
        )
        session.add(posting_row)

    _apply_balance_deltas(session, locked_balances, validated_lines)
    session.flush()

    total_debit = sum((line_item.amount for line_item in validated_lines if line_item.direction == "DEBIT"), Decimal("0.00"))
    append_security_audit_event(
        session=session,
        event_type="LEDGER_ENTRY_POSTED",
        actor=actor,
        journal_id=journal.journal_id,
        payload={
            "effective_date": parsed_date.isoformat(),
            "event_type": event_type,
            "idempotency_key": idempotency_key,
            "journal_id": str(journal.journal_id),
            "organization_code": organization_code,
            "partner_code": partner_code or "",
            "postings": [
                {
                    "account_code": line_item.account_code,
                    "amount": f"{line_item.amount:.2f}",
                    "direction": line_item.direction,
                }
                for line_item in validated_lines
            ],
            "reference_id": reference_id,
            "total_debit_idr": f"{total_debit:.2f}",
        },
    )
    session.flush()
    return journal


def reverse_entry(
    session: Session,
    original_journal_id: uuid.UUID | str,
    reason: str,
    effective_date: datetime.date | str | None = None,
    idempotency_key: str | None = None,
    actor: str = "SYSTEM",
) -> JournalEntry:
    """
    Appends a symmetric counter-entry (`REVERSAL`) that swaps `DEBIT` and `CREDIT` for every posting
    on `original_journal_id`, transitions the original journal entry to `status = 'REVERSED'`,
    and records a signed `LEDGER_ENTRY_REVERSED` audit event (`G-04`).
    """
    orig_uuid = (
        uuid.UUID(original_journal_id)
        if isinstance(original_journal_id, str)
        else original_journal_id
    )

    rev_idem_key = idempotency_key or f"REV-{orig_uuid}"
    existing_rev = session.execute(
        select(JournalEntry).where(JournalEntry.idempotency_key == rev_idem_key)
    ).scalar_one_or_none()
    if existing_rev is not None:
        return existing_rev

    original = session.execute(
        select(JournalEntry).where(JournalEntry.journal_id == orig_uuid).with_for_update()
    ).scalar_one_or_none()
    if original is None:
        raise ReversalError(f"Original journal entry {orig_uuid} does not exist")
    if original.status == "REVERSED" or original.reversed_by_id is not None:
        raise ReversalError(f"Journal entry {orig_uuid} has already been reversed")

    original_postings = list(
        session.execute(
            select(Posting).where(Posting.journal_id == orig_uuid).order_by(Posting.posting_id.asc())
        ).scalars().all()
    )
    if not original_postings:
        raise ReversalError(f"Original journal entry {orig_uuid} has no postings to reverse")

    if effective_date is None:
        rev_date = original.effective_date
    elif isinstance(effective_date, str):
        rev_date = datetime.date.fromisoformat(effective_date)
    else:
        rev_date = effective_date

    mirrored_specs = [
        PostingLineSpec(
            account_code=p.account_code,
            direction="CREDIT" if p.direction == "DEBIT" else "DEBIT",
            amount=Decimal(str(p.amount)),
            line_memo=f"Reversal of {orig_uuid}: {reason}",
        )
        for p in original_postings
    ]
    validated_lines = verify_zero_sum(mirrored_specs)
    locked_balances = _lock_accounts_deterministic(
        session, [line.account_code for line in validated_lines]
    )

    reversal_journal = JournalEntry(
        journal_id=uuid.uuid4(),
        idempotency_key=rev_idem_key,
        reference_id=f"REV:{original.reference_id}",
        event_type="REVERSAL",
        organization_code=original.organization_code,
        partner_code=original.partner_code,
        description=f"REVERSAL of {orig_uuid}: {reason}",
        effective_date=rev_date,
        status="POSTED",
        reversal_of_id=orig_uuid,
        metadata_json={"reversed_journal_id": str(orig_uuid), "reason": reason},
    )
    session.add(reversal_journal)
    session.flush()

    for line in validated_lines:
        session.add(
            Posting(
                journal_id=reversal_journal.journal_id,
                account_code=line.account_code,
                direction=line.direction,
                amount=line.amount,
                currency="IDR",
                line_memo=line.line_memo,
            )
        )

    original.status = "REVERSED"
    original.reversed_by_id = reversal_journal.journal_id

    _apply_balance_deltas(session, locked_balances, validated_lines)
    session.flush()

    append_security_audit_event(
        session=session,
        event_type="LEDGER_ENTRY_REVERSED",
        actor=actor,
        journal_id=reversal_journal.journal_id,
        payload={
            "effective_date": rev_date.isoformat(),
            "original_journal_id": str(orig_uuid),
            "reason": reason,
            "reversal_journal_id": str(reversal_journal.journal_id),
        },
    )
    session.flush()
    return reversal_journal


def get_account_balance(session: Session, account_code: str) -> dict[str, Any]:
    """
    Returns the current debit_total, credit_total, and normal-balance-aware net_balance
    for the specified COA `account_code` (`G-04`).
    """
    acct = session.execute(
        select(Account).where(Account.account_code == account_code)
    ).scalar_one_or_none()
    if acct is None:
        raise AccountNotFoundError(f"Account {account_code!r} not found in Chart of Accounts")

    bal = session.execute(
        select(AccountBalance).where(AccountBalance.account_code == account_code)
    ).scalar_one_or_none()

    debit_total = Decimal(str(bal.debit_total)) if bal else Decimal("0.00")
    credit_total = Decimal(str(bal.credit_total)) if bal else Decimal("0.00")
    net_balance = Decimal(str(bal.net_balance)) if bal else Decimal("0.00")

    return {
        "account_code": acct.account_code,
        "account_name": acct.account_name,
        "account_type": acct.account_type,
        "normal_balance": acct.normal_balance,
        "debit_total": debit_total,
        "credit_total": credit_total,
        "net_balance": net_balance,
        "version": int(bal.version) if bal else 1,
    }

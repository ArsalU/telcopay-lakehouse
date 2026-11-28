"""
TelcoPay Lakehouse - SQLAlchemy 2.0 ORM Models for Double-Entry Ledger & Audit DMZ
"""

from __future__ import annotations

import datetime
import uuid
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BIGINT,
    Boolean,
    CheckConstraint,
    Computed,
    Date,
    DateTime,
    ForeignKey,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    """Declarative base for TelcoPay Ledger ORM models."""


class Account(Base):
    """Chart of Accounts (COA 1110-5120)."""

    __tablename__ = "accounts"

    account_code: Mapped[str] = mapped_column(String(16), primary_key=True)
    account_name: Mapped[str] = mapped_column(String(128), nullable=False)
    account_type: Mapped[str] = mapped_column(String(16), nullable=False)
    normal_balance: Mapped[str] = mapped_column(String(8), nullable=False)
    role_description: Mapped[str] = mapped_column(String(255), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False, default="IDR")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    balance: Mapped[AccountBalance | None] = relationship("AccountBalance", back_populates="account", uselist=False)


class AccountBalance(Base):
    """Pessimistically locked running account balance snapshot."""

    __tablename__ = "account_balances"

    account_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("accounts.account_code"), primary_key=True
    )
    debit_total: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False, default=Decimal("0.00"))
    credit_total: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False, default=Decimal("0.00"))
    net_balance: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False, default=Decimal("0.00"))
    version: Mapped[int] = mapped_column(BIGINT, nullable=False, default=1)
    updated_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    account: Mapped[Account] = relationship("Account", back_populates="balance")


class JournalEntry(Base):
    """Immutable Double-Entry Journal Header."""

    __tablename__ = "journal_entries"

    journal_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    reference_id: Mapped[str] = mapped_column(String(128), nullable=False)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    organization_code: Mapped[str] = mapped_column(String(32), nullable=False, default="TELCOPAY")
    partner_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    effective_date: Mapped[datetime.date] = mapped_column(Date, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="POSTED")
    reversed_by_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("journal_entries.journal_id"), nullable=True
    )
    reversal_of_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("journal_entries.journal_id"), nullable=True
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    posted_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    postings: Mapped[list[Posting]] = relationship(
        "Posting", back_populates="journal_entry", cascade="all, delete-orphan"
    )


class Posting(Base):
    """Immutable Double-Entry Posting Line (DEBIT / CREDIT)."""

    __tablename__ = "postings"
    __table_args__ = (
        CheckConstraint("direction IN ('DEBIT', 'CREDIT')", name="chk_posting_direction"),
        CheckConstraint("amount > 0", name="chk_posting_amount_positive"),
    )

    posting_id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    journal_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("journal_entries.journal_id"), nullable=False
    )
    account_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("accounts.account_code"), nullable=False
    )
    direction: Mapped[str] = mapped_column(String(8), nullable=False)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    signed_amount: Mapped[Decimal] = mapped_column(
        Numeric(18, 2),
        Computed("CASE WHEN direction = 'DEBIT' THEN amount ELSE -amount END", persisted=True),
    )
    currency: Mapped[str] = mapped_column(String(3), nullable=False, default="IDR")
    line_memo: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    journal_entry: Mapped[JournalEntry] = relationship("JournalEntry", back_populates="postings")


class SecurityAuditEvent(Base):
    """Cryptographic Audit DMZ Event (RFC 8785 JCS + SHA-256 Hash Chain + Ed25519 Signature)."""

    __tablename__ = "security_audit_events"

    seq_no: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), nullable=False, unique=True, default=uuid.uuid4
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    actor: Mapped[str] = mapped_column(String(64), nullable=False, default="SYSTEM")
    journal_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("journal_entries.journal_id"), nullable=True
    )
    payload_jcs: Mapped[str] = mapped_column(Text, nullable=False)
    prev_event_hash: Mapped[str] = mapped_column(String(72), nullable=False)
    event_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    ed25519_public_key: Mapped[str] = mapped_column(String(64), nullable=False)
    ed25519_signature: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

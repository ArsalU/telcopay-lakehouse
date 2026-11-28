"""
telcopay_orchestration/ops/recon_adjustment.py
==============================================
Reconciliation Break Adjustment Engine (Phase 4b.3).
Provides an auditable reverse-ETL loop to resolve explained reconciliation breaks
by posting balanced Double-Entry Ledger journal entries.

Guards:
  - Account codes loaded strictly from recon/adjustment_accounts.yaml (zero hardcoded codes).
  - post_entry signatures exactly preserved.
  - Scope strictly limited to financial ledger break adjustments.
"""

from __future__ import annotations

import datetime
import logging
import pathlib
from decimal import Decimal
from typing import Any

import yaml
from sqlalchemy.orm import Session

from ledger.common.posting import post_entry, verify_zero_sum
from telcopay_orchestration.utils.tolerances import RECON_TOLERANCE_IDR

logger = logging.getLogger("telcopay.recon_adjustment")

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
CONFIG_PATH = REPO_ROOT / "recon" / "adjustment_accounts.yaml"


def load_adjustment_accounts(config_path: pathlib.Path | None = None) -> dict[str, Any]:
    """Loads COA account mappings for reconciliation adjustments from YAML."""
    p = config_path or CONFIG_PATH
    if not p.exists():
        raise FileNotFoundError(f"Reconciliation adjustment accounts mapping not found at {p}")
    with p.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    return data.get("legs", {})


def post_reconciliation_break_adjustment(
    session: Session,
    leg_id: str,
    settlement_date: str | datetime.date,
    break_id: str,
    amount_idr: Decimal | float | int,
    organization_code: str = "TELCOPAY",
    actor: str = "RECON_ENGINE",
    is_approved: bool = False,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Posts an automated or approved double-entry adjustment for a reconciliation break.

    Rules:
      1. Auto-adjust only if abs(amount_idr) <= RECON_TOLERANCE_IDR or if explicitly approved.
      2. Deterministic idempotency key: ADJ_RECON_{leg_id}_{date}_{break_id}.
      3. Tagged with origin='RECON_ADJUSTMENT' to prevent downstream clearing feedback loops.
      4. Zero-sum debit/credit balance verified before posting.
    """
    amt = Decimal(str(amount_idr)).quantize(Decimal("0.01"))
    if amt <= Decimal("0.00"):
        raise ValueError(f"Adjustment amount must be positive, got {amt}")

    # Enforce approval threshold
    if amt > RECON_TOLERANCE_IDR and not is_approved:
        raise PermissionError(
            f"Adjustment amount {amt} IDR exceeds tolerance {RECON_TOLERANCE_IDR} IDR and requires explicit human approval."
        )

    date_str = str(settlement_date)
    mapping = load_adjustment_accounts()
    leg_config = mapping.get(leg_id)
    if not leg_config:
        raise KeyError(f"No adjustment COA mapping defined for reconciliation leg: {leg_id}")

    debit_acc = str(leg_config["debit_account"])
    credit_acc = str(leg_config["credit_account"])
    event_type = str(leg_config.get("event_type", "RECON_ADJUSTMENT"))
    leg_desc = str(leg_config.get("description", "Reconciliation Break Adjustment"))

    idempotency_key = f"ADJ_RECON_{leg_id}_{date_str}_{break_id}"
    reference_id = f"BRK-{break_id}"
    entry_desc = f"{leg_desc} [Break: {break_id}, Date: {date_str}]"

    postings_spec = [
        {"account_code": debit_acc, "direction": "DEBIT", "amount": amt},
        {"account_code": credit_acc, "direction": "CREDIT", "amount": amt},
    ]

    # Pre-verify zero sum
    verify_zero_sum(postings_spec)

    entry_metadata = {
        "origin": "RECON_ADJUSTMENT",
        "leg_id": leg_id,
        "break_id": break_id,
        "settlement_date": date_str,
        **(metadata or {}),
    }

    entry = post_entry(
        session=session,
        idempotency_key=idempotency_key,
        reference_id=reference_id,
        event_type=event_type,
        description=entry_desc,
        effective_date=date_str,
        postings=postings_spec,
        organization_code=organization_code,
        partner_code=None,
        actor=actor,
        metadata=entry_metadata,
    )

    logger.info(
        "Successfully posted recon adjustment journal %s for break %s on leg %s",
        entry.journal_id,
        break_id,
        leg_id,
    )

    return {
        "journal_id": str(entry.journal_id),
        "idempotency_key": idempotency_key,
        "status": entry.status,
        "effective_date": date_str,
        "amount_idr": float(amt),
        "debit_account": debit_acc,
        "credit_account": credit_acc,
        "origin": "RECON_ADJUSTMENT",
    }

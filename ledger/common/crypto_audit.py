"""
TelcoPay Lakehouse - Cryptographic Audit DMZ (RFC 8785 JCS + SHA-256 + Ed25519)
====================================================================================
Implements:
1. RFC 8785 JSON Canonicalization Scheme (JCS) deterministic serialization.
2. Monotonic SHA-256 hash chaining anchored at GENESIS_0000...0000.
3. Ed25519 asymmetric digital signatures over each chained event hash.
4. Full-chain cryptographic replay verification for tamper detection.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from ledger.config import (
    DEFAULT_ED25519_SEED_HEX,
    DEFAULT_ED25519_SEED_HEX_GENERATOR,
    GENESIS_PREV_HASH,
)
from ledger.models.models import SecurityAuditEvent

AUDIT_CHAIN_ADVISORY_LOCK_ID = 8842109


class AuditChainTamperError(RuntimeError):
    """Raised when cryptographic audit chain verification detects tampering."""


@dataclass(frozen=True)
class AuditChainVerificationReport:
    """Structured result of replaying and verifying security_audit_events."""

    is_valid: bool
    total_events: int
    genesis_hash: str
    terminal_event_hash: str
    public_key_hex: str
    errors: list[str]


def _normalize_for_jcs(value: Any) -> Any:
    """Recursively normalizes Python types into RFC 8785 JCS-compatible primitives."""
    if value is None or isinstance(value, bool | str | int):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise ValueError("RFC 8785 JCS forbids NaN or Infinity float values")
        if value == 0.0:
            return 0
        if value.is_integer() and abs(value) < 1e15:
            return int(value)
        return value
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        # RFC 8785 requires lexicographical sorting by UTF-16 code units (standard Unicode code point order for BMP)
        return {str(k): _normalize_for_jcs(v) for k, v in sorted(value.items(), key=lambda item: str(item[0]))}
    if isinstance(value, list | tuple):
        return [_normalize_for_jcs(item) for item in value]
    return str(value)


def canonicalize_jcs(payload: dict[str, Any]) -> str:
    """
    Serializes a dictionary according to RFC 8785 JSON Canonicalization Scheme (JCS):
    - Object keys sorted lexicographically.
    - No whitespace between tokens (separators=(',', ':')).
    - UTF-8 unescaped characters where valid JSON permits (ensure_ascii=False).
    """
    normalized = _normalize_for_jcs(payload)
    return json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_event_hash(
    prev_event_hash: str,
    event_type: str,
    actor: str,
    payload_jcs: str,
) -> str:
    """
    Computes the SHA-256 hex digest over the canonical preimage:
    SHA256(prev_event_hash || "|" || event_type || "|" || actor || "|" || payload_jcs)
    """
    preimage = f"{prev_event_hash}|{event_type}|{actor}|{payload_jcs}".encode()
    return hashlib.sha256(preimage).hexdigest()


def get_ed25519_keypair(seed_hex: str | None = None) -> tuple[Ed25519PrivateKey, str]:
    """
    Loads the Ed25519 private signing key from ED25519_PRIVATE_KEY_HEX (32-byte hex seed)
    and returns (private_key, public_key_hex).
    Fails closed if TELCOPAY_ENV != 'local' and ED25519_PRIVATE_KEY_HEX is unset.
    """
    env = os.getenv("TELCOPAY_ENV", "local")
    signer_role = os.getenv("TELCOPAY_SIGNER_ROLE", "system").lower()

    if seed_hex:
        resolved_seed_hex = seed_hex
    elif signer_role == "generator":
        key = os.getenv("ED25519_PRIVATE_KEY_HEX_GENERATOR")
        if not key:
            if env != "local":
                raise RuntimeError("ED25519_PRIVATE_KEY_HEX_GENERATOR must be set when TELCOPAY_ENV != 'local'")
            key = DEFAULT_ED25519_SEED_HEX_GENERATOR
        resolved_seed_hex = key
    else:
        key = os.getenv("ED25519_PRIVATE_KEY_HEX")
        if not key:
            if env != "local":
                raise RuntimeError("ED25519_PRIVATE_KEY_HEX must be set when TELCOPAY_ENV != 'local'")
            key = DEFAULT_ED25519_SEED_HEX
        resolved_seed_hex = key

    seed_bytes = bytes.fromhex(resolved_seed_hex)
    if len(seed_bytes) != 32:
        raise ValueError("Ed25519 private key seed must be exactly 32 bytes (64 hex chars)")
    priv_key = Ed25519PrivateKey.from_private_bytes(seed_bytes)
    pub_bytes = priv_key.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    return priv_key, pub_bytes.hex()


def sign_event_hash(event_hash: str, private_key: Ed25519PrivateKey | None = None) -> tuple[str, str]:
    """
    Signs a 64-character hex event_hash using Ed25519.
    Returns (signature_hex_128, public_key_hex_64).
    """
    if private_key is None:
        private_key, pub_hex = get_ed25519_keypair()
    else:
        pub_bytes = private_key.public_key().public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )
        pub_hex = pub_bytes.hex()

    signature_bytes = private_key.sign(event_hash.encode("utf-8"))
    return signature_bytes.hex(), pub_hex


def verify_event_signature(event_hash: str, signature_hex: str, public_key_hex: str) -> bool:
    """Verifies an Ed25519 signature over event_hash using the 32-byte raw public key."""
    try:
        pub_key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key_hex))
        pub_key.verify(bytes.fromhex(signature_hex), event_hash.encode("utf-8"))
        return True
    except (InvalidSignature, ValueError):
        return False


def append_security_audit_event(
    session: Session,
    event_type: str,
    payload: dict[str, Any],
    actor: str = "SYSTEM",
    journal_id: uuid.UUID | None = None,
) -> SecurityAuditEvent:
    """
    Appends a new cryptographically signed and SHA-256 hash-chained event to security_audit_events.
    Uses a transaction-scoped PostgreSQL advisory lock to serialize concurrent audit chain appends.
    """
    session.execute(text(f"SELECT pg_advisory_xact_lock({AUDIT_CHAIN_ADVISORY_LOCK_ID})"))

    last_event = session.execute(
        select(SecurityAuditEvent).order_by(SecurityAuditEvent.seq_no.desc()).limit(1)
    ).scalar_one_or_none()

    prev_hash = last_event.event_hash if last_event is not None else GENESIS_PREV_HASH
    payload_jcs = canonicalize_jcs(payload)
    event_hash = compute_event_hash(
        prev_event_hash=prev_hash,
        event_type=event_type,
        actor=actor,
        payload_jcs=payload_jcs,
    )
    signature_hex, pub_hex = sign_event_hash(event_hash)

    audit_event = SecurityAuditEvent(
        event_id=uuid.uuid4(),
        event_type=event_type,
        actor=actor,
        journal_id=journal_id,
        payload_jcs=payload_jcs,
        prev_event_hash=prev_hash,
        event_hash=event_hash,
        ed25519_public_key=pub_hex,
        ed25519_signature=signature_hex,
    )
    session.add(audit_event)
    session.flush()
    return audit_event


def verify_audit_chain(
    session: Session,
    raise_on_error: bool = False,
    trusted_pubkeys: list[str] | set[str] | None = None,
) -> AuditChainVerificationReport:
    """
    Replays all events in security_audit_events in ascending seq_no order:
    1. Checks monotonic continuity of prev_event_hash -> event_hash from GENESIS_PREV_HASH.
    2. Re-canonicalizes payload_jcs via RFC 8785 JCS to detect JSON formatting tampering.
    3. Recomputes SHA-256 event_hash and compares with stored event_hash.
    4. Verifies Ed25519 signature using ed25519_public_key.
    5. Verifies public key is in trusted_pubkeys if allowlist is provided.
    """
    events = list(
        session.execute(select(SecurityAuditEvent).order_by(SecurityAuditEvent.seq_no.asc())).scalars().all()
    )

    if not events:
        if trusted_pubkeys:
            default_pub_hex = next(iter(trusted_pubkeys))
        else:
            _, default_pub_hex = get_ed25519_keypair()
        return AuditChainVerificationReport(
            is_valid=True,
            total_events=0,
            genesis_hash=GENESIS_PREV_HASH,
            terminal_event_hash=GENESIS_PREV_HASH,
            public_key_hex=default_pub_hex,
            errors=[],
        )

    errors: list[str] = []
    expected_prev_hash = GENESIS_PREV_HASH
    expected_seq_no = events[0].seq_no

    trusted_set = set(trusted_pubkeys) if trusted_pubkeys else None

    for idx, ev in enumerate(events):
        if idx > 0 and ev.seq_no <= expected_seq_no:
            errors.append(f"Non-monotonic seq_no at index {idx}: got {ev.seq_no} after {expected_seq_no}")
        expected_seq_no = ev.seq_no

        if ev.prev_event_hash != expected_prev_hash:
            errors.append(
                f"Broken hash chain at seq_no={ev.seq_no}: expected prev_event_hash={expected_prev_hash}, "
                f"found {ev.prev_event_hash}"
            )

        if trusted_set and ev.ed25519_public_key not in trusted_set:
            errors.append(
                f"Untrusted Ed25519 public key at seq_no={ev.seq_no}: "
                f"key {ev.ed25519_public_key} is not in trusted allowlist"
            )

        try:
            parsed_payload = json.loads(ev.payload_jcs)
            recanonicalized = canonicalize_jcs(parsed_payload)
            if recanonicalized != ev.payload_jcs:
                errors.append(f"RFC 8785 JCS canonicalization mismatch at seq_no={ev.seq_no}")
        except Exception as exc:
            errors.append(f"Invalid JSON in payload_jcs at seq_no={ev.seq_no}: {exc}")
            recanonicalized = ev.payload_jcs

        recomputed_hash = compute_event_hash(
            prev_event_hash=ev.prev_event_hash,
            event_type=ev.event_type,
            actor=ev.actor,
            payload_jcs=recanonicalized,
        )
        if recomputed_hash != ev.event_hash:
            errors.append(
                f"Event hash mismatch at seq_no={ev.seq_no}: recomputed={recomputed_hash} != stored={ev.event_hash}"
            )

        if not verify_event_signature(ev.event_hash, ev.ed25519_signature, ev.ed25519_public_key):
            errors.append(f"Invalid Ed25519 signature at seq_no={ev.seq_no} (event_id={ev.event_id})")

        expected_prev_hash = ev.event_hash

    is_valid = len(errors) == 0
    report = AuditChainVerificationReport(
        is_valid=is_valid,
        total_events=len(events),
        genesis_hash=GENESIS_PREV_HASH,
        terminal_event_hash=events[-1].event_hash,
        public_key_hex=events[-1].ed25519_public_key,
        errors=errors,
    )
    if raise_on_error and not is_valid:
        raise AuditChainTamperError("; ".join(errors))
    return report

#!/usr/bin/env python3
"""
TelcoPay Lakehouse - Standalone Cryptographic Audit Chain Verifier CLI
===========================================================================
Replays `security_audit_events` in `seq_no` order, recomputes RFC 8785 JCS
canonical JSON + SHA-256 hash chains from `GENESIS_0000...`, and verifies
every Ed25519 digital signature.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ledger.client import LedgerClient
from ledger.config import get_ledger_db_url


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify TelcoPay Cryptographic Audit DMZ (RFC 8785 JCS + SHA-256 + Ed25519)"
    )
    parser.add_argument(
        "--db-url",
        default=None,
        help="PostgreSQL connection URL (defaults to LEDGER_DB_URL or TEST_LEDGER_DB_URL if --test-db)",
    )
    parser.add_argument(
        "--test-db",
        action="store_true",
        help="Verify against the isolated test_ledger_postgres database (:5436)",
    )
    parser.add_argument(
        "--trusted-pubkey",
        default=None,
        help="Comma-separated trusted 64-char hex Ed25519 public key(s) (or TRUSTED_ED25519_PUBKEY env var)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit verification report as JSON",
    )
    args = parser.parse_args(argv)

    trusted_raw = args.trusted_pubkey or os.getenv("TRUSTED_ED25519_PUBKEY", "")
    trusted_pubkeys = [k.strip() for k in trusted_raw.split(",") if k.strip()] if trusted_raw else None

    resolved_url = args.db_url or get_ledger_db_url(use_test_db=args.test_db)
    client = LedgerClient(db_url=resolved_url, use_test_db=args.test_db)
    report = client.verify_audit_dmz(raise_on_error=False, trusted_pubkeys=trusted_pubkeys)

    if args.json:
        print(
            json.dumps(
                {
                    "is_valid": report.is_valid,
                    "total_events": report.total_events,
                    "genesis_hash": report.genesis_hash,
                    "terminal_event_hash": report.terminal_event_hash,
                    "public_key_hex": report.public_key_hex,
                    "errors": report.errors,
                },
                indent=2,
            )
        )
    else:
        status_str = "PASS (100% Cryptographic Integrity)" if report.is_valid else "FAIL (TAMPERING DETECTED)"
        print("=" * 76)
        print("TelcoPay Lakehouse - Cryptographic Audit DMZ Verification Report")
        print("=" * 76)
        print(f"  Status             : {status_str}")
        print(f"  Events Verified    : {report.total_events}")
        print(f"  Genesis Anchor     : {report.genesis_hash}")
        print(f"  Terminal Chain Hash: {report.terminal_event_hash}")
        print(f"  Ed25519 Public Key : {report.public_key_hex}")
        if report.errors:
            print("  Errors Detected    :")
            for err in report.errors:
                print(f"    - {err}")
        print("=" * 76)

    return 0 if report.is_valid else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""
scripts/migrate_ledger.py
=========================
TelcoPay Lakehouse - Idempotent, Drift-Protected PostgreSQL Migration Runner
Applies ledger/migrations/001..006.sql in order, recording and validating SHA-256 checksums
in public.schema_migrations (Guardrail G-04).
"""

from __future__ import annotations

import argparse
import hashlib
import os
import pathlib
import sys

from sqlalchemy import create_engine, text

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
MIGRATIONS_DIR = REPO_ROOT / "ledger" / "migrations"

from ledger.config import get_ledger_db_url


def compute_sha256(content: str) -> str:
    """Calculates SHA-256 hex digest of file text using UTF-8 normalization."""
    # Normalize CRLF to LF to avoid OS-dependent newline hashing discrepancies
    normalized = content.replace("\r\n", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def apply_ledger_migrations(
    db_url: str | None = None,
    max_migration_num: int = 6,
    check_only: bool = False,
) -> list[str]:
    """
    Applies PostgreSQL migrations 001..00N in order:
    - Enforces public.schema_migrations table.
    - Fails loud on migration drift (SHA-256 mismatch against recorded migration).
    - Idempotently applies unapplied migrations within transactional blocks.
    """
    resolved_db_url = (
        db_url
        or os.environ.get("POSTGRES_URL")
        or get_ledger_db_url()
    )
    engine = create_engine(resolved_db_url, isolation_level="AUTOCOMMIT")

    with engine.connect() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS public.schema_migrations (
                    version TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                );
                """
            )
        )

    # Read applied migrations
    applied_map: dict[str, str] = {}
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT version, sha256 FROM public.schema_migrations")).fetchall()
        for v, s in rows:
            applied_map[str(v)] = str(s)

    sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    newly_applied: list[str] = []

    for sql_file in sql_files:
        prefix = sql_file.name.split("_", 1)[0]
        if not prefix.isdigit() or int(prefix) > max_migration_num:
            continue

        raw_sql = sql_file.read_text(encoding="utf-8")
        current_sha = compute_sha256(raw_sql)
        version_key = sql_file.name

        if version_key in applied_map:
            recorded_sha = applied_map[version_key]
            if recorded_sha != current_sha:
                raise RuntimeError(
                    f"MIGRATION DRIFT DETECTED: {version_key} has recorded SHA-256 {recorded_sha}, "
                    f"but file has SHA-256 {current_sha}. Refusing to proceed."
                )
            print(f"  [OK] {version_key} already applied (SHA: {current_sha[:8]}).")
        else:
            if check_only:
                raise RuntimeError(f"Unapplied migration found during --check-only: {version_key}")
            print(f"  [APPLY] Executing {version_key} (SHA: {current_sha[:8]})...")
            with engine.connect() as conn:
                with conn.begin():
                    conn.execute(text(raw_sql))
                    conn.execute(
                        text(
                            """
                            INSERT INTO public.schema_migrations (version, sha256, applied_at)
                            VALUES (:version, :sha256, now())
                            """
                        ),
                        {"version": version_key, "sha256": current_sha},
                    )
            newly_applied.append(version_key)
            applied_map[version_key] = current_sha

    engine.dispose()
    return newly_applied


def main() -> int:
    parser = argparse.ArgumentParser(description="TelcoPay Ledger Schema Migration Runner")
    parser.add_argument("--db-url", type=str, default=None, help="Target PostgreSQL connection URL")
    parser.add_argument("--max-migration", type=int, default=6, help="Maximum migration number to apply")
    parser.add_argument("--check-only", action="store_true", help="Fail if any migrations are unapplied or drifted")
    args = parser.parse_args()

    print("\n================================================================================")
    print("  TELCOPAY LAKEHOUSE - LEDGER MIGRATION RUNNER")
    print("================================================================================\n")
    try:
        applied = apply_ledger_migrations(
            db_url=args.db_url,
            max_migration_num=args.max_migration,
            check_only=args.check_only,
        )
        print(f"\nMigration execution finished: {len(applied)} new migrations applied.\n")
        return 0
    except Exception as exc:
        print(f"\n[FAIL] Migration error: {exc}\n", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

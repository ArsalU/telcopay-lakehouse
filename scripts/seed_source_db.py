"""
scripts/seed_source_db.py
=========================
TelcoPay Lakehouse - Unified Synthetic OLTP & 5-Source Seeding Entry Point.

Repairs all 3 legacy quickstart seeding bugs:
  1. Defaults to PostgreSQL port 5434, user `oltp_admin`, pass `oltp_secret`, database `telcopay_oltp`.
  2. Includes `source_sheet_status = 'SUCCESS'` and `organization_code = 'TELCOPAY'` so rows are never
     silently dropped by `int_transactions_enriched.sql`.
  3. Delegates to `scripts.seed_multi_source.run_full_multi_source_seed` to populate all 5 sources,
     the Double-Entry Ledger, Cryptographic Audit DMZ, and MinIO Parquet lookups (`catalog_products`,
     `partner_tiers`), while also exposing `init_schema` and `seed_all_files` for backward compatibility.

Presets:
  --preset quickstart  : 3 days, 500 rows/day  (fast 5-source + ledger E2E verification)
  --preset standard    : 7 days, 2000 rows/day
  --preset benchmark   : 30 days, 5000 rows/day
"""

from __future__ import annotations

import argparse
import datetime
import logging
import os
from typing import Any

from ledger.client import LedgerClient
from ledger.config import _require_or_local_default
from scripts.seed_multi_source import (
    bootstrap_clickhouse_raw_schema,
    run_full_multi_source_seed,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("telcopay.seed_oltp")


def init_schema(db_url: str | None = None) -> None:
    """Applies PostgreSQL migrations 001-007 idempotently and bootstraps ClickHouse `raw.*` tables."""
    from sqlalchemy import text

    client = LedgerClient(db_url=db_url)
    with client.engine.begin() as conn:
        has_accounts = conn.execute(
            text("SELECT to_regclass('public.accounts') IS NOT NULL")
        ).scalar()
    if not has_accounts:
        client.apply_migrations(max_migration_num=7)
    bootstrap_clickhouse_raw_schema()


def seed_all_files(
    days: int = 3,
    rows_per_day: int = 500,
    start_date: str = "2026-06-01",
    anomaly_mode: str = "NONE",
) -> dict[str, Any]:
    """Seeds all 5 sources, Double-Entry Ledger, MinIO Parquet lookups, and ClickHouse `raw.*`."""
    return run_full_multi_source_seed(
        days=days,
        rows_per_day=rows_per_day,
        start_date=start_date,
        anomaly_mode=anomaly_mode,
    )


def run_seeder(
    days: int,
    rows_per_day: int,
    start_date: datetime.date,
    anomaly_mode: str = "NONE",
) -> dict[str, Any]:
    """Runs the full TelcoPay 5-source seeder."""
    os.environ.setdefault("POSTGRES_HOST", "127.0.0.1")
    os.environ.setdefault("POSTGRES_PORT", "5434")
    os.environ.setdefault("POSTGRES_USER", "oltp_admin")
    os.environ.setdefault("POSTGRES_PASSWORD", _require_or_local_default("POSTGRES_PASSWORD", "oltp_secret"))
    os.environ.setdefault("POSTGRES_DB", "telcopay_oltp")

    logger.info(
        "Seeding TelcoPay 5-source lakehouse (%d days, %d rows/day, start=%s, anomaly=%s)...",
        days,
        rows_per_day,
        start_date.isoformat(),
        anomaly_mode,
    )
    return run_full_multi_source_seed(
        days=days,
        rows_per_day=rows_per_day,
        start_date=start_date.isoformat(),
        anomaly_mode=anomaly_mode,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="TelcoPay Lakehouse Synthetic 5-Source Seeder")
    parser.add_argument("--preset", choices=["quickstart", "standard", "benchmark"], default="quickstart")
    parser.add_argument("--days", type=int, help="Override number of days")
    parser.add_argument("--rows-per-day", type=int, help="Override rows per day")
    parser.add_argument("--start-date", default="2026-06-01", help="Start date (YYYY-MM-DD)")
    parser.add_argument(
        "--anomaly-mode",
        default="NONE",
        choices=["NONE", "MISSING_IN_BILLER", "PRICE_MISMATCH", "UNRECORDED_TOPUP"],
        help="Optional anomaly injection mode",
    )
    args = parser.parse_args()

    presets = {
        "quickstart": (3, 500),
        "standard": (7, 2000),
        "benchmark": (30, 5000),
    }

    days, rows = presets[args.preset]
    if args.days:
        days = args.days
    if args.rows_per_day:
        rows = args.rows_per_day

    start = datetime.date.fromisoformat(args.start_date)
    run_seeder(days, rows, start, anomaly_mode=args.anomaly_mode)


if __name__ == "__main__":
    main()

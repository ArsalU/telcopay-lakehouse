"""
dlt_ingest/driver.py
====================
TelcoPay Lakehouse - Multi-Source Declarative Ingestion Driver

Architecture:
  - Source 1: TelcoPay OLTP transactions & Double-Entry Ledger postings from PostgreSQL (`telcopay_oltp`).
  - Source 2: SCD2 Master Lookups (`catalog_products`, `partner_tiers`) exported directly from PostgreSQL
    SCD2 tables to MinIO Parquet (`s3://telcopay-data-lake-raw/raw_parquet/`), with zero `.xlsx` files.

CLI Usage:
  python dlt_ingest/driver.py --source all
  python dlt_ingest/driver.py --source transactions
  python dlt_ingest/driver.py --source lookups
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from generator.simulators.master_api_service import export_lookups_to_minio
from ledger.config import _require_or_local_default, get_ledger_db_url

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("TelcoPay.driver")


def get_postgres_credentials() -> str:
    """Resolve PostgreSQL connection string with environment fallbacks (G-03)."""
    if "SOURCES__POSTGRES__CREDENTIALS" in os.environ:
        return os.environ["SOURCES__POSTGRES__CREDENTIALS"]

    user = os.environ.get("POSTGRES_USER", "oltp_admin")
    password = _require_or_local_default("POSTGRES_PASSWORD", "oltp_secret")
    host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
    port = os.environ.get("POSTGRES_PORT", "5434" if host in ("localhost", "127.0.0.1") else "5432")
    db = os.environ.get("POSTGRES_DB", "telcopay_oltp")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def ingest_master_lookups(db_url: str | None = None, bucket_name: str | None = None) -> dict:
    """Exports `catalog_products` and `partner_tiers` Parquet lookups to MinIO without Excel files."""
    resolved_db = db_url or get_ledger_db_url()
    result = export_lookups_to_minio(db_url=resolved_db, bucket_name=bucket_name)
    logger.info(
        "Exported master lookups to MinIO: catalog_products=%d, partner_tiers=%d",
        result["catalog_products_count"],
        result["partner_tiers_count"],
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="TelcoPay Lakehouse - Bronze Ingestion Driver")
    parser.add_argument(
        "--source",
        choices=["transactions", "lookups", "all"],
        default="all",
        help="Which source to ingest: 'transactions', 'lookups', or 'all'.",
    )
    args = parser.parse_args()

    if args.source in ("lookups", "all"):
        logger.info("--- Exporting SCD2 Master Lookups to MinIO Bronze Parquet ---")
        ingest_master_lookups()

    if args.source in ("transactions", "all"):
        logger.info("--- Syncing TelcoPay Multi-Source Bronze Tables ---")
        from scripts.seed_multi_source import sync_all_sources_to_clickhouse_raw

        sync_all_sources_to_clickhouse_raw()


if __name__ == "__main__":
    main()

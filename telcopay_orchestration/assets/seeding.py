"""
telcopay_orchestration/assets/seeding.py
========================================
TelcoPay Lakehouse - Deterministic 5-Source & Double-Entry Ledger Seeding Asset.
"""


import logging
import sys
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Output, asset

BASE_DIR = Path(__file__).resolve().parents[2]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

logger = logging.getLogger("telcopay.seeding_asset")


@asset(
    name="seed_source_oltp",
    group_name="upstream_simulation",
    description=(
        "Seeds all 5 TelcoPay Lakehouse sources (PostgreSQL OLTP + Double-Entry Ledger, "
        "SCD2 Master Data + MinIO Parquet Lookups, CoreTelco Biller SFTP CSVs, BNV/FCSB Bank CSVs, "
        "and VoucherHub Reseller CSVs) and syncs ClickHouse `raw.*`."
    ),
)
def seed_source_oltp_asset(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    from scripts.seed_multi_source import run_full_multi_source_seed

    context.log.info("Running TelcoPay 5-Source & Double-Entry Ledger seeding...")
    summary = run_full_multi_source_seed(days=3, rows_per_day=500, anomaly_mode="NONE")
    context.log.info("5-Source seeding completed: %s", summary)
    return Output(
        value=summary,
        metadata={
            "days": summary["days"],
            "rows_per_day": summary["rows_per_day"],
            "oltp_transactions_seeded": summary["oltp_transactions_seeded"],
            "voucherhub_rows_seeded": summary["voucherhub_rows_seeded"],
            "biller_settlement_rows_seeded": summary["biller_settlement_rows_seeded"],
            "bank_mutations_seeded": summary["bank_mutations_seeded"],
        },
    )

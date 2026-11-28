"""
telcopay_orchestration/assets/bronze.py
=======================================
TelcoPay Lakehouse - Zone 2 Apache Iceberg Bronze Lifecycle & Maintenance Assets.

Provides:
  - `expire_and_cleanup_bronze_iceberg`: Scheduled maintenance asset to expire snapshots
    older than retention window and clean up unreferenced orphan files.
"""

from __future__ import annotations

import logging
from typing import Any

from dagster import AssetExecutionContext, Output, asset

from dlt_ingest.iceberg_catalog import (
    expire_old_iceberg_snapshots,
    remove_orphan_files,
)

logger = logging.getLogger("telcopay.bronze")

BRONZE_TABLES = [
    "transactions",
    "voucherhub_transactions",
]


@asset(
    group_name="2_bronze_staging",
    description="Maintenance asset: expires old Iceberg snapshots and purges unreferenced orphan files.",
)
def expire_and_cleanup_bronze_iceberg(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    """Runs retention snapshot expiration and orphan file purging across Iceberg bronze tables."""
    results: dict[str, Any] = {}
    for tbl in BRONZE_TABLES:
        try:
            exp_res = expire_old_iceberg_snapshots(namespace="bronze", table_name=tbl, retention_days=31)
            orphans = remove_orphan_files(table_name=tbl, older_than_days=32, namespace="bronze")
            results[tbl] = {
                "expiration": exp_res,
                "orphan_files_deleted": len(orphans),
            }
            context.log.info("Bronze table %s maintenance: expired=%s, deleted_orphans=%d", tbl, exp_res, len(orphans))
        except Exception as exc:
            context.log.warning("Could not run maintenance for bronze table %s: %s", tbl, exc)
            results[tbl] = {"error": str(exc)}

    return Output(results)

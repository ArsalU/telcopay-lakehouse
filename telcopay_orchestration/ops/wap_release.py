"""
telcopay_orchestration/ops/wap_release.py
=========================================
Dagster operator op and job to release an approved HELD partition from
`raw.<t>__held` into production `raw.<t>`.
"""

from __future__ import annotations

import logging
from typing import Any

from dagster import Field, String, job, op

from dlt_ingest.manifest import execute_clickhouse_sql, record_manifest_entry

logger = logging.getLogger("telcopay.wap_release")


def release_held_partition(
    raw_table_full_name: str,
    partition_val: str,
    source: str | None = None,
    sha256: str | None = None,
) -> dict[str, Any]:
    """
    Promotes an audited HELD partition from raw.<t>__held into live raw.<t>
    using atomic ClickHouse REPLACE PARTITION, then updates ops.ingestion_manifest.
    """
    ch_db, ch_tbl = raw_table_full_name.split(".", 1)
    held_table = f"{raw_table_full_name}__held"

    part_key = execute_clickhouse_sql(
        f"SELECT partition_key FROM system.tables WHERE database = '{ch_db}' AND name = '{ch_tbl}__held'"
    ).strip()

    # Verify held table exists and has rows for this partition
    where_part = f"WHERE toString({part_key}) = '{partition_val}'" if part_key else ""
    count_raw = execute_clickhouse_sql(f"SELECT count() FROM {held_table} {where_part}")
    if int(count_raw or 0) == 0:
        raise RuntimeError(f"No held rows found in {held_table} for partition '{partition_val}' to promote.")

    # Execute atomic partition replacement
    replace_sql = f"ALTER TABLE {raw_table_full_name} REPLACE PARTITION '{partition_val}' FROM {held_table}"
    execute_clickhouse_sql(replace_sql)

    # Delete only the promoted partition from the held table (preserve other held partitions)
    if part_key:
        execute_clickhouse_sql(
            f"ALTER TABLE {held_table} DELETE WHERE toString({part_key}) = '{partition_val}' SETTINGS mutations_sync = 1"
        )
    else:
        execute_clickhouse_sql(f"TRUNCATE TABLE {held_table}")

    # Update manifest to PUBLISHED, preserving HELD sha256 if caller omitted sha256
    src = source or ch_tbl
    date_iso = partition_val
    if len(partition_val) == 8 and partition_val.isdigit():
        date_iso = f"{partition_val[:4]}-{partition_val[4:6]}-{partition_val[6:8]}"

    resolved_sha = sha256
    if not resolved_sha:
        found_sha = execute_clickhouse_sql(
            f"SELECT sha256 FROM ops.ingestion_manifest FINAL "
            f"WHERE source = '{src}' AND file_date = '{date_iso}' AND status = 'HELD' "
            f"ORDER BY updated_at DESC LIMIT 1 FORMAT TabSeparated"
        ).strip()
        resolved_sha = found_sha or ("0" * 64)

    target_sha = resolved_sha
    record_manifest_entry(
        source=src,
        file_name=f"{src}_{partition_val}.parquet",
        file_date=date_iso,
        sha256=target_sha,
        row_count=int(count_raw),
        trailer_count=None,
        status="PUBLISHED",
        reason="promoted_via_wap_release_op",
    )
    logger.info("Successfully released HELD partition %s from %s into %s", partition_val, held_table, raw_table_full_name)
    return {
        "table": raw_table_full_name,
        "partition": partition_val,
        "rows_promoted": int(count_raw),
        "status": "PUBLISHED",
    }


@op(
    name="release_held_load_op",
    description="Promotes approved HELD partitions from raw.<t>__held into live raw.<t> via REPLACE PARTITION",
    config_schema={
        "table": Field(String, default_value="raw.transactions", is_required=False),
        "partition": Field(String, default_value="20260601", is_required=False),
        "sha256": Field(String, is_required=False),
        "source": Field(String, is_required=False),
    },
)
def release_held_load_op(context) -> dict[str, Any]:
    cfg = context.op_config or {}
    table = cfg.get("table", "raw.transactions")
    partition = cfg.get("partition", "20260601")
    sha256 = cfg.get("sha256")
    source = cfg.get("source")
    return release_held_partition(raw_table_full_name=table, partition_val=partition, source=source, sha256=sha256)


@job(
    name="release_held_load_job",
    description="Promotes an approved Tier 3 HELD partition into live raw tables.",
)
def release_held_load_job():
    release_held_load_op()

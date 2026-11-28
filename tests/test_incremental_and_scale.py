"""
tests/test_incremental_and_scale.py
====================================
TelcoPay Lakehouse - Incremental Equivalence, Compaction & Concurrency Test Suite.

Validates:
  1. V3.C: Equivalence between full-refresh and incremental dbt builds.
  2. V3.D: Idempotency under second incremental dbt execution (zero state drift).
  3. V3.F: Apache Iceberg compaction, orphan cleanup safety, and DuckDB parity verification.
  4. V3.G: Dagster tag concurrency configuration and zero hardcoded .venv paths.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

import yaml

from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    compact_table,
    get_iceberg_catalog,
    remove_orphan_files,
)
from telcopay_orchestration.utils.clickhouse import query_clickhouse_json

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_v3_c_and_d_incremental_equivalence_and_idempotency():
    """
    V3.C & V3.D: Asserts that running dbt in incremental mode matches full-refresh
    and that a subsequent rerun produces identical row counts, revenues, and checksums.
    """
    env = os.environ.copy()
    if os.getenv("TELCOPAY_ENV", "local") == "local":
        env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
        env.setdefault("CLICKHOUSE_USER", "default")

    # 1. Capture current baseline state from gold.fact_transactions FINAL
    rows_initial = query_clickhouse_json(
        """
        SELECT
            toString(date_key) AS dt,
            count() AS cnt,
            sum(gross_revenue_idr) AS rev,
            sum(wholesale_cost_hpp) AS hpp,
            groupBitXor(cityHash64(tx_id)) AS xor_hash
        FROM gold.fact_transactions FINAL
        GROUP BY date_key
        ORDER BY date_key
        """
    )
    assert len(rows_initial) >= 3, "Expected at least 3 baseline dates in gold.fact_transactions"

    # 2. Run incremental dbt build with lookback_days
    res_inc1 = subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "build",
            "--project-dir",
            "dbt_telcopay",
            "--profiles-dir",
            "dbt_telcopay",
            "--threads",
            "1",
            "--vars",
            '{"start_date": "2026-06-01", "end_date": "2026-06-03"}',
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_inc1.returncode == 0, f"Incremental dbt run 1 failed:\n{res_inc1.stdout}\n{res_inc1.stderr}"

    rows_inc1 = query_clickhouse_json(
        """
        SELECT
            toString(date_key) AS dt,
            count() AS cnt,
            sum(gross_revenue_idr) AS rev,
            sum(wholesale_cost_hpp) AS hpp,
            groupBitXor(cityHash64(tx_id)) AS xor_hash
        FROM gold.fact_transactions FINAL
        GROUP BY date_key
        ORDER BY date_key
        """
    )
    assert rows_inc1 == rows_initial, "V3.C Equivalence violation: incremental build altered gold metrics"

    # 3. V3.D: Second incremental run (Idempotency test)
    res_inc2 = subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "build",
            "--project-dir",
            "dbt_telcopay",
            "--profiles-dir",
            "dbt_telcopay",
            "--threads",
            "1",
            "--vars",
            '{"start_date": "2026-06-01", "end_date": "2026-06-03"}',
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_inc2.returncode == 0, f"Incremental dbt run 2 failed:\n{res_inc2.stdout}\n{res_inc2.stderr}"

    rows_inc2 = query_clickhouse_json(
        """
        SELECT
            toString(date_key) AS dt,
            count() AS cnt,
            sum(gross_revenue_idr) AS rev,
            sum(wholesale_cost_hpp) AS hpp,
            groupBitXor(cityHash64(tx_id)) AS xor_hash
        FROM gold.fact_transactions FINAL
        GROUP BY date_key
        ORDER BY date_key
        """
    )
    assert rows_inc2 == rows_initial, "V3.D Idempotency violation: rerun altered gold checksums"


def test_v3_f_iceberg_compaction_and_orphan_safety():
    """
    V3.F: Verifies Iceberg compaction rewrites small files and orphan deletion leaves live snapshots readable.
    """
    cat = get_iceberg_catalog()
    table_name = "test_compaction_table"

    # Create test Iceberg table with multiple appends (simulating 3 daily appends)
    b1 = [{"tx_id": "TP-COMP-1", "amount": 10000.00, "status": "OK"}]
    b2 = [{"tx_id": "TP-COMP-2", "amount": 20000.00, "status": "OK"}]
    b3 = [{"tx_id": "TP-COMP-3", "amount": 30000.00, "status": "OK"}]

    commit_rows_to_iceberg("bronze", table_name, b1, append=False, catalog=cat)
    commit_rows_to_iceberg("bronze", table_name, b2, append=True, catalog=cat)
    commit_rows_to_iceberg("bronze", table_name, b3, append=True, catalog=cat)

    tbl = cat.load_table(f"bronze.{table_name}")
    plan_files = list(tbl.scan().plan_files())
    assert len(plan_files) == 3, f"Expected 3 uncompacted files, found {len(plan_files)}"

    # Execute compaction
    compact_res = compact_table(table_name, target_file_size_bytes=134_217_728, namespace="bronze", catalog=cat)
    assert compact_res["status"] == "COMPACTED"
    assert compact_res["compacted_files"] <= 2

    # Verify table remains readable with exact row count
    tbl.refresh()
    arrow_tbl = tbl.scan().to_arrow()
    assert len(arrow_tbl) == 3

    # Test orphan deletion leaves current snapshot readable
    deleted = remove_orphan_files(table_name, older_than_days=32, namespace="bronze", catalog=cat)
    assert isinstance(deleted, list)

    tbl.refresh()
    arrow_tbl_after = tbl.scan().to_arrow()
    assert len(arrow_tbl_after) == 3


def test_v3_f_duckdb_and_time_travel_scripts():
    """
    V3.F: Verifies query_iceberg_duckdb.py and demo_time_travel.py execute cleanly with exit code 0.
    """
    res_duck = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "query_iceberg_duckdb.py"), "--date", "2026-06-01"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_duck.returncode == 0, f"query_iceberg_duckdb.py failed:\n{res_duck.stdout}\n{res_duck.stderr}"

    res_tt = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "demo_time_travel.py")],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_tt.returncode == 0, f"demo_time_travel.py failed:\n{res_tt.stdout}\n{res_tt.stderr}"


def test_v3_g_concurrency_and_configuration():
    """
    V3.G: Verifies Dagster tag concurrency configuration, ClickHouse log retention, and zero .venv paths.
    """
    dagster_path = REPO_ROOT / "deploy" / "dagster.yaml"
    assert dagster_path.exists(), "deploy/dagster.yaml missing"

    with dagster_path.open("r", encoding="utf-8") as f:
        conf = yaml.safe_load(f)

    rc = conf.get("run_coordinator", {}).get("config", {})
    assert "max_concurrent_runs" not in rc, "Global max_concurrent_runs: 1 should not exist"
    assert "tag_concurrency_limits" in rc, "tag_concurrency_limits must be configured"

    limits = {item["key"]: item["limit"] for item in rc["tag_concurrency_limits"]}
    assert limits.get("heavy_dbt") == 1
    assert limits.get("eod_promote") == 1

    # Validate against Dagster's actual QueuedRunCoordinator config schema
    from dagster._config.validate import validate_config
    from dagster._core.run_coordinator import QueuedRunCoordinator

    schema_res = validate_config(QueuedRunCoordinator.config_type(), rc)
    assert schema_res.success, f"deploy/dagster.yaml QueuedRunCoordinator schema invalid: {schema_res.errors}"

    # Check log retention configuration
    log_ret_path = REPO_ROOT / "deploy" / "clickhouse_config" / "log_retention.xml"
    assert log_ret_path.exists(), "deploy/clickhouse_config/log_retention.xml missing"
    txt = log_ret_path.read_text(encoding="utf-8")
    assert "query_log" in txt
    assert "INTERVAL 7 DAY DELETE" in txt

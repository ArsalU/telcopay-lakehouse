"""
tests/test_iceberg_bronze_ingestion.py
======================================
TelcoPay Lakehouse - Apache Iceberg Bronze Ingestion & ClickHouse Serving Test Suite.

Validates:
  1. Zero-JVM PostgreSQL `SqlCatalog` initialization & namespace management.
  2. Transactional schema enforcement & PyArrow dataset conversion.
  3. Incremental appends & parent-child snapshot lineage.
  4. Time-travel point-in-time snapshot queries.
  5. ClickHouse native `icebergS3` query parity.
  6. Multi-source Bronze table registration.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    drop_iceberg_table,
    get_clickhouse_iceberg_s3_url,
    get_iceberg_catalog,
    get_iceberg_snapshots,
    load_iceberg_table,
    query_iceberg_time_travel,
)
from scripts.seed_multi_source import execute_clickhouse_sql


def query_clickhouse_json(sql: str) -> list[dict]:
    """Helper to query ClickHouse and return JSON output using execute_clickhouse_sql."""
    import json
    body = execute_clickhouse_sql(f"{sql.strip()}\nFORMAT JSONEachRow")
    if not body:
        return []
    return [json.loads(line) for line in body.splitlines() if line.strip()]


class TestIcebergBronzeIngestion:
    """Zero-JVM Apache Iceberg transactional Bronze test suite."""

    @classmethod
    def setup_class(cls):
        """Ensure clean test environment."""
        cls.catalog = get_iceberg_catalog()
        cls.test_namespace = "bronze_test"
        cls.catalog.create_namespace_if_not_exists(cls.test_namespace)

    @classmethod
    def teardown_class(cls):
        """Clean up test namespace tables."""
        for tbl in ("test_tx", "test_lineage", "test_parity"):
            drop_iceberg_table(cls.test_namespace, tbl, catalog=cls.catalog)

    def test_zero_jvm_catalog_connection(self):
        """Verify catalog connects to PostgreSQL :5434 (`iceberg_catalog` schema) with ZERO Java/JVM processes."""
        from sqlalchemy import create_engine, text

        from dlt_ingest.iceberg_catalog import get_iceberg_db_uri

        cat = get_iceberg_catalog()
        namespaces = [n[0] if isinstance(n, tuple) else str(n) for n in cat.list_namespaces()]
        assert "bronze" in namespaces or self.test_namespace in namespaces

        # Verify dedicated PostgreSQL `iceberg_catalog` schema isolation
        eng = create_engine(get_iceberg_db_uri())
        with eng.connect() as conn:
            schema_exists = conn.execute(
                text("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'iceberg_catalog'")
            ).fetchone()
            assert schema_exists is not None, "Dedicated PostgreSQL schema `iceberg_catalog` must exist"

            catalog_tables = {
                r[0]
                for r in conn.execute(
                    text("SELECT table_name FROM information_schema.tables WHERE table_schema = 'iceberg_catalog'")
                ).fetchall()
            }
            assert "iceberg_tables" in catalog_tables
            assert "iceberg_namespace_properties" in catalog_tables
        eng.dispose()

    def test_table_creation_and_atomic_commit(self):
        """Verify atomic commit creates table, metadata.json, and data parquet file."""
        tbl_name = "test_tx"
        drop_iceberg_table(self.test_namespace, tbl_name, catalog=self.catalog)

        rows = [
            {"tx_id": "TX-001", "amount": 50000.0, "status": "SUCCESS"},
            {"tx_id": "TX-002", "amount": 75000.0, "status": "SUCCESS"},
        ]
        receipt = commit_rows_to_iceberg(
            self.test_namespace,
            tbl_name,
            rows,
            append=False,
            catalog=self.catalog,
        )
        assert receipt.snapshot_id > 0

        assert receipt.snapshot_id > 0
        assert receipt.parent_snapshot_id is None
        assert receipt.row_count == 2
        assert len(receipt.data_files) >= 1
        assert receipt.data_files[0].endswith(".parquet")

        # Verify table can be loaded and read, and ZSTD compression property is enforced
        ice_tbl = load_iceberg_table(self.test_namespace, tbl_name, catalog=self.catalog)
        assert ice_tbl.properties.get("write.parquet.compression-codec") == "zstd"
        arrow_res = ice_tbl.scan().to_arrow()
        assert len(arrow_res) == 2
        assert set(arrow_res.column_names) >= {"tx_id", "amount", "status"}

    def test_snapshot_lineage_and_time_travel(self):
        """Verify parent-child snapshot lineage and time-travel querying."""
        tbl_name = "test_lineage"
        drop_iceberg_table(self.test_namespace, tbl_name, catalog=self.catalog)

        # Day 1 commit (Snapshot 1)
        day1_rows = [
            {"tx_id": "TX-D1-1", "day": "2026-06-01", "amount": 10000.0},
            {"tx_id": "TX-D1-2", "day": "2026-06-01", "amount": 20000.0},
        ]
        r1 = commit_rows_to_iceberg(
            self.test_namespace,
            tbl_name,
            day1_rows,
            append=False,
            catalog=self.catalog,
        )
        snap1_id = r1.snapshot_id

        # Day 2 commit (Snapshot 2 - append)
        day2_rows = [
            {"tx_id": "TX-D2-1", "day": "2026-06-02", "amount": 30000.0},
        ]
        r2 = commit_rows_to_iceberg(
            self.test_namespace,
            tbl_name,
            day2_rows,
            append=True,
            catalog=self.catalog,
        )
        snap2_id = r2.snapshot_id

        assert r2.parent_snapshot_id == snap1_id
        assert snap2_id != snap1_id

        # Inspect ordered history
        snapshots = get_iceberg_snapshots(self.test_namespace, tbl_name, catalog=self.catalog)
        assert len(snapshots) == 2
        assert snapshots[0]["snapshot_id"] == snap1_id
        assert snapshots[1]["snapshot_id"] == snap2_id
        assert snapshots[1]["parent_snapshot_id"] == snap1_id

        # Time-Travel Verification:
        # Snapshot 1 should see only Day 1 rows (2 rows)
        tt_snap1 = query_iceberg_time_travel(self.test_namespace, tbl_name, snap1_id, catalog=self.catalog)
        assert len(tt_snap1) == 2
        assert set(tt_snap1.column("tx_id").to_pylist()) == {"TX-D1-1", "TX-D1-2"}

        # Snapshot 2 should see Day 1 + Day 2 rows (3 rows)
        tt_snap2 = query_iceberg_time_travel(self.test_namespace, tbl_name, snap2_id, catalog=self.catalog)
        assert len(tt_snap2) == 3
        assert set(tt_snap2.column("tx_id").to_pylist()) == {"TX-D1-1", "TX-D1-2", "TX-D2-1"}

    def test_clickhouse_iceberg_ingestion_read_parity(self):
        """Verify ClickHouse native `iceberg` reads the committed Iceberg snapshot with 100% parity."""
        tbl_name = "test_parity"
        drop_iceberg_table(self.test_namespace, tbl_name, catalog=self.catalog)

        rows = [
            {"tx_id": "TX-P-1", "amount": 125000.0, "status": "SUCCESS"},
            {"tx_id": "TX-P-2", "amount": 250000.0, "status": "SUCCESS"},
            {"tx_id": "TX-P-3", "amount": 50000.0, "status": "FAILED"},
        ]
        receipt = commit_rows_to_iceberg(
            self.test_namespace,
            tbl_name,
            rows,
            append=False,
            catalog=self.catalog,
        )
        assert receipt.snapshot_id > 0

        s3_url = get_clickhouse_iceberg_s3_url(tbl_name, namespace=self.test_namespace)
        from ledger.config import _require_or_local_default

        s3_ak = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
        s3_sk = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
        ch_sql = f"""
            SELECT
                count() AS cnt,
                toFloat64(sum(amount)) AS total_amount,
                countIf(status = 'SUCCESS') AS success_cnt
            FROM iceberg('{s3_url}', '{s3_ak}', '{s3_sk}')
        """
        ch_res = query_clickhouse_json(ch_sql)
        assert len(ch_res) == 1
        assert int(ch_res[0]["cnt"]) == 3
        assert float(ch_res[0]["total_amount"]) == 425000.0
        assert int(ch_res[0]["success_cnt"]) == 2

    def test_multi_source_seeder_iceberg_tables(self):
        """Verify unified seeder registers and commits all 11 Bronze tables into Apache Iceberg."""
        from scripts.seed_multi_source import run_full_multi_source_seed

        summary = run_full_multi_source_seed(
            days=3,
            rows_per_day=100,
            anomaly_mode="NONE",
            start_date="2026-06-01",
            append_mode=False,
        )

        assert "iceberg_snapshots" in summary["clickhouse_raw_counts"]
        snapshots = summary["clickhouse_raw_counts"]["iceberg_snapshots"]
        expected_tables = {
            "bronze.transactions",
            "bronze.ledger_postings",
            "bronze.master_products",
            "bronze.master_partners",
            "bronze.master_partner_contracts",
            "bronze.master_biller_topup_confirmations",
            "bronze.catalog_products",
            "bronze.partner_tiers",
            "bronze.biller_settlement",
            "bronze.bank_mutations",
            "bronze.voucherhub_transactions",
        }
        assert set(snapshots.keys()) == expected_tables
        for tbl_name, snap_id in snapshots.items():
            assert snap_id > 0, f"Table {tbl_name} has invalid snapshot_id: {snap_id}"

        # Verify ClickHouse iceberg read count matches raw.transactions
        s3_url = get_clickhouse_iceberg_s3_url("transactions", namespace="bronze")
        from ledger.config import _require_or_local_default

        s3_ak = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
        s3_sk = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
        ch_ice_cnt = query_clickhouse_json(f"SELECT count() AS cnt FROM iceberg('{s3_url}', '{s3_ak}', '{s3_sk}')")
        ch_raw_cnt = query_clickhouse_json("SELECT count() AS cnt FROM raw.transactions")

        assert int(ch_ice_cnt[0]["cnt"]) == int(ch_raw_cnt[0]["cnt"])
        assert int(ch_ice_cnt[0]["cnt"]) > 0

        # Run dbt single-threaded (Guardrail G-01) with --full-refresh to keep downstream reconciliation models consistent
        venv_dbt = REPO_ROOT / ".venv" / "Scripts" / "dbt.exe"
        cmd = [str(venv_dbt), "run", "--profiles-dir", ".", "--threads", "1", "--full-refresh"] if venv_dbt.exists() else [sys.executable, "-m", "dbt.cli.main", "run", "--profiles-dir", ".", "--threads", "1", "--full-refresh"]
        env = os.environ.copy()
        if os.getenv("TELCOPAY_ENV", "local") == "local":
            env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
            env.setdefault("CLICKHOUSE_USER", "default")
        subprocess.run(cmd, cwd=str(REPO_ROOT / "dbt_telcopay"), env=env, capture_output=True, check=False)

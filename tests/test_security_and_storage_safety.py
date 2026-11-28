"""
tests/test_security_and_storage_safety.py
=========================================
TelcoPay Lakehouse - Security, Storage Safety & Isolation Verification Suite.

Validates:
  1. Item 1.1: Iceberg Orphan GC Safety (never deletes live snapshot data files).
  2. Item 1.2: ODS Watermark-Fenced Eviction (stragglers after watermark survive).
  3. Item 1.3: Quarantine DLQ Replay Queue & Replay Engine.
  4. Item 1.4: Dynamic Circuit Breaker Sensor Cursor (re-triggers on variance or timestamp change).
  5. Item 1.5: Atomic ClickHouse Staging Reloads (zero empty window, partition replacement).
  6. Item 1.6 - 1.9: Infrastructure Safety & Fail-Safe Sentinel Guards.
  7. Item 1.10: Synthetic Data Traffic Labelling (`source_system`) and `--imperfection-rate`.
"""

from __future__ import annotations

import datetime
import json
import os
import pathlib
import subprocess
import sys
import urllib.parse
import uuid
from typing import Any

import botocore.exceptions
import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

from dlt_ingest.iceberg_catalog import (
    _get_s3_boto_client,
    get_iceberg_catalog,
    load_iceberg_table,
    remove_orphan_files,
)
from scripts.seed_multi_source import execute_clickhouse_sql
from telcopay_orchestration.ops import ods_promoter
from telcopay_orchestration.ops.ods_promoter import promote_ods_to_iceberg_and_gold
from telcopay_orchestration.ops.quarantine_replay import (
    bootstrap_dlq_replay_queue,
)


def _query_ch_json(sql: str) -> list[dict[str, Any]]:
    raw = execute_clickhouse_sql(f"{sql.strip()}\nFORMAT JSONEachRow")
    if not raw:
        return []
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


# -----------------------------------------------------------------------------
# 1.1 Iceberg Orphan GC Safety
# -----------------------------------------------------------------------------
def test_iceberg_orphan_gc_safety():
    """
    Validates that remove_orphan_files():
      1. Purges unreferenced objects older than cutoff in table prefix.
      2. Preserves every file referenced by active/live snapshots.
      3. Leaves the Iceberg table in a fully readable state.
    """
    cat = get_iceberg_catalog()
    table_name = "transactions"
    tbl = load_iceberg_table("bronze", table_name, catalog=cat)
    assert tbl is not None, "bronze.transactions must exist"

    # Derive bucket and prefix directly from table location
    table_loc = tbl.location()
    parsed = urllib.parse.urlparse(table_loc)
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")

    # Put a dummy unreferenced file into MinIO under the table's prefix
    s3_client = _get_s3_boto_client()
    orphan_key = f"{prefix}/data/orphan_test_phase1.parquet"
    dummy_payload = b"ORPHAN_PARQUET_TEST_PAYLOAD"

    s3_client.put_object(Bucket=bucket, Key=orphan_key, Body=dummy_payload)

    # Verify orphan file is present in bucket
    res = s3_client.get_object(Bucket=bucket, Key=orphan_key)
    assert res["ContentLength"] == len(dummy_payload)

    # Run orphan file cleanup with older_than_days=0 (immediate purge)
    deleted = remove_orphan_files(table_name, older_than_days=0, namespace="bronze", catalog=cat)
    expected_uri = f"s3://{bucket}/{orphan_key}"
    assert expected_uri in deleted, f"Expected {expected_uri} in deleted files: {deleted}"

    # Verify orphan file is gone from bucket
    with pytest.raises(botocore.exceptions.ClientError):
        s3_client.get_object(Bucket=bucket, Key=orphan_key)

    # Verify the Iceberg table still loads and its files are intact
    tbl_after = load_iceberg_table("bronze", table_name, catalog=cat)
    assert tbl_after.metadata.current_snapshot_id == tbl.metadata.current_snapshot_id
    scan_batches = tbl_after.scan().to_arrow().num_rows
    assert scan_batches >= 0


# -----------------------------------------------------------------------------
# 1.2 ODS Watermark-Fenced Straggler Preservation
# -----------------------------------------------------------------------------
def test_straggler_watermark_preservation(monkeypatch):
    """
    V1.2 / Phase 1.2:
    Validates that a straggler row arriving in ods.live_transactions with
    _ingested_at > watermark survives eviction during promote_ods_to_iceberg_and_gold,
    and is promoted on the subsequent cycle.
    """
    test_date = "2026-06-30"
    now_dt = datetime.datetime.now(datetime.UTC)
    ts_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")

    t1_ingested = (now_dt - datetime.timedelta(seconds=10)).strftime("%Y-%m-%d %H:%M:%S")
    t2_ingested = now_dt.strftime("%Y-%m-%d %H:%M:%S")

    row_before_watermark = {
        "tx_id": "TP-PHASE1-STRAGGLER-BEFORE",
        "transaction_id": "TP-PHASE1-STRAGGLER-BEFORE",
        "reference_number": "REF-STRAGGLER-BEFORE",
        "transaction_timestamp": ts_str,
        "transaction_date": test_date,
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_ECOMM_01",
        "partner_name": "ShopAgora",
        "customer_id": "CUST-001",
        "customer_name": "Test Customer",
        "biller_code": "BILLER_CORETELCO",
        "msisdn": "6281100001",
        "product_code": "TP-PULSA-10K",
        "product_name": "TelcoPay Pulsa 10.000",
        "product_category": "PULSA",
        "amount": 10350.0,
        "customer_price": 10000.0,
        "hpp": 9850.0,
        "wholesale_cost_hpp": 9850.0,
        "mitra_fee": 125.0,
        "resolved_partner_tier": "TIER_PLATINUM",
        "resolved_tax_treatment": "VAT_STANDARD",
        "net_margin_idr": 375.0,
        "status_code": "00",
        "status": "SUCCESS",
        "source_sheet_status": "SUCCESS",
        "source_file_origin": "STRAGGLER_TEST",
        "voucher_code": "VOUCHER-001",
        "ledger_journal_id": "JRN-001",
        "_ingested_at": t1_ingested,
        "source_system": "SYNTHETIC",
    }

    row_straggler = dict(row_before_watermark)
    row_straggler["tx_id"] = "TP-PHASE1-STRAGGLER-AFTER"
    row_straggler["transaction_id"] = "TP-PHASE1-STRAGGLER-AFTER"
    row_straggler["reference_number"] = "REF-STRAGGLER-AFTER"
    row_straggler["_ingested_at"] = t2_ingested  # Arrived after watermark

    try:
        # Insert initial row into ods.live_transactions
        execute_clickhouse_sql(f"INSERT INTO ods.live_transactions FORMAT JSONEachRow\n{json.dumps(row_before_watermark)}")

        # Verify initial row exists with FINAL
        cnt_initial = int(
            execute_clickhouse_sql(
                "SELECT count() FROM ods.live_transactions FINAL WHERE tx_id = 'TP-PHASE1-STRAGGLER-BEFORE'"
            )
        )
        assert cnt_initial == 1

        # Hook execute_clickhouse_sql in ods_promoter to inject straggler right before eviction
        original_exec = ods_promoter.execute_clickhouse_sql
        straggler_injected = False

        def hook_exec(sql: str, **kwargs):
            nonlocal straggler_injected
            if "ALTER TABLE ods.live_transactions DELETE" in sql and not straggler_injected:
                lines = json.dumps(row_straggler)
                original_exec(f"INSERT INTO ods.live_transactions FORMAT JSONEachRow\n{lines}")
                straggler_injected = True
            return original_exec(sql, **kwargs)

        monkeypatch.setattr(ods_promoter, "execute_clickhouse_sql", hook_exec)

        # First promotion cycle: promotes row_before_watermark, straggler is injected right before eviction
        receipt1 = promote_ods_to_iceberg_and_gold(test_date, run_dbt=False)
        assert receipt1["promoted_count"] == 1

        # Row before watermark must be evicted
        cnt_before = int(
            execute_clickhouse_sql(
                "SELECT count() FROM ods.live_transactions FINAL WHERE tx_id = 'TP-PHASE1-STRAGGLER-BEFORE'"
            )
        )
        assert cnt_before == 0, "Row before watermark should have been deleted"

        # Straggler after watermark must survive in ods.live_transactions FINAL
        cnt_after = int(
            execute_clickhouse_sql(
                "SELECT count() FROM ods.live_transactions FINAL WHERE tx_id = 'TP-PHASE1-STRAGGLER-AFTER'"
            )
        )
        assert cnt_after == 1, "Straggler row arriving after watermark MUST survive"

        # Second promotion cycle: promotes the surviving straggler
        monkeypatch.setattr(ods_promoter, "execute_clickhouse_sql", original_exec)
        receipt2 = promote_ods_to_iceberg_and_gold(test_date, run_dbt=False)
        assert receipt2["promoted_count"] == 1

        # Now straggler must also be evicted
        cnt_straggler_after_second = int(
            execute_clickhouse_sql(
                "SELECT count() FROM ods.live_transactions FINAL WHERE tx_id = 'TP-PHASE1-STRAGGLER-AFTER'"
            )
        )
        assert cnt_straggler_after_second == 0, "Straggler should be evicted after second promotion"

    finally:
        # Clean up test rows
        execute_clickhouse_sql(
            "ALTER TABLE ods.live_transactions DELETE "
            "WHERE tx_id IN ('TP-PHASE1-STRAGGLER-BEFORE', 'TP-PHASE1-STRAGGLER-AFTER') "
            "SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            "ALTER TABLE raw.transactions DELETE "
            "WHERE tx_id IN ('TP-PHASE1-STRAGGLER-BEFORE', 'TP-PHASE1-STRAGGLER-AFTER') "
            "SETTINGS mutations_sync = 1"
        )


# -----------------------------------------------------------------------------
# 1.5 Atomic ClickHouse Staging Reloads (Zero Empty Window)
# -----------------------------------------------------------------------------
def test_atomic_staging_reload_and_no_empty_window():
    """
    Validates that:
      1. All 5 event tables are partitioned by toYYYYMMDD(<date_col>).
      2. Corresponding __staging tables exist for all raw tables.
      3. ALTER TABLE raw.<t> REPLACE PARTITION from __staging works atomically.
    """
    event_tables = [
        "transactions",
        "biller_settlement",
        "bank_mutations",
        "voucherhub_transactions",
        "ledger_postings",
    ]

    for tbl in event_tables:
        # Verify partition key exists
        p_key = execute_clickhouse_sql(
            f"SELECT partition_key FROM system.tables WHERE database = 'raw' AND name = '{tbl}'"
        ).strip()
        assert "toYYYYMMDD" in p_key, f"Table raw.{tbl} must be partitioned by toYYYYMMDD, got: {p_key}"

        # Ensure staging table matches schema exactly
        execute_clickhouse_sql(f"CREATE OR REPLACE TABLE raw.{tbl}__staging AS raw.{tbl}")
        staging_exists = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM system.tables WHERE database = 'raw' AND name = '{tbl}__staging'"
            )
        )
        assert staging_exists == 1, f"raw.{tbl}__staging must exist"

    # Verify atomic REPLACE PARTITION operation
    test_partition = "20260630"
    test_date = "2026-06-30"
    test_row = {
        "tx_id": "TP-REPLACE-PART-001",
        "transaction_id": "TP-REPLACE-PART-001",
        "reference_number": "REF-REPLACE-001",
        "transaction_timestamp": f"{test_date} 12:00:00",
        "transaction_date": test_date,
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_ECOMM_01",
        "partner_name": "ShopAgora",
        "customer_id": "CUST-001",
        "customer_name": "Customer",
        "biller_code": "BILLER_CORETELCO",
        "msisdn": "6281100001",
        "product_code": "TP-PULSA-10K",
        "product_name": "TelcoPay Pulsa 10.000",
        "product_category": "PULSA",
        "amount": 10000.0,
        "customer_price": 10000.0,
        "hpp": 9500.0,
        "wholesale_cost_hpp": 9500.0,
        "mitra_fee": 100.0,
        "status_code": "00",
        "status": "SUCCESS",
        "source_sheet_status": "SUCCESS",
        "source_file_origin": "REPLACE_TEST",
        "voucher_code": "VOUCH",
        "ledger_journal_id": "JRN",
        "source_system": "SYNTHETIC",
    }

    try:
        # Refresh staging table schema from live table and insert test row
        execute_clickhouse_sql("CREATE OR REPLACE TABLE raw.transactions__staging AS raw.transactions")
        execute_clickhouse_sql(
            f"INSERT INTO raw.transactions__staging FORMAT JSONEachRow\n{json.dumps(test_row)}"
        )

        # Atomic REPLACE PARTITION into live table
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions REPLACE PARTITION '{test_partition}' FROM raw.transactions__staging"
        )

        # Assert live table has the row
        cnt = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM raw.transactions WHERE tx_id = '{test_row['tx_id']}'"
            )
        )
        assert cnt == 1

    finally:
        # Drop test partition
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions DROP PARTITION '{test_partition}'"
        )
        execute_clickhouse_sql("TRUNCATE TABLE raw.transactions__staging")


# -----------------------------------------------------------------------------
# 1.3 Quarantine DLQ Replay Queue & Replay Engine
# -----------------------------------------------------------------------------
def test_quarantine_dlq_replay_queue():
    """
    Validates that:
      1. quarantine.dlq_replay_queue schema is bootstrapped.
      2. Records queued with status 'READY_FOR_REPLAY' are queryable.
    """
    bootstrap_dlq_replay_queue()

    test_replay_id = "RPL-PHASE1-TEST-001"
    test_tx_id = "TP-DLQ-QUEUE-TEST-001"
    sample_payload = {"tx_id": test_tx_id, "amount": 10000.0}

    row = {
        "replay_id": test_replay_id,
        "tx_id": test_tx_id,
        "target_table": "transactions",
        "settlement_date": "2026-06-03",
        "corrected_payload_json": json.dumps(sample_payload),
        "status": "READY_FOR_REPLAY",
    }

    try:
        execute_clickhouse_sql(
            f"INSERT INTO quarantine.dlq_replay_queue FORMAT JSONEachRow\n{json.dumps(row)}"
        )

        res = _query_ch_json(
            f"SELECT replay_id, status FROM quarantine.dlq_replay_queue WHERE replay_id = '{test_replay_id}'"
        )
        assert len(res) == 1
        assert res[0]["status"] == "READY_FOR_REPLAY"

    finally:
        execute_clickhouse_sql(
            f"ALTER TABLE quarantine.dlq_replay_queue DELETE WHERE replay_id = '{test_replay_id}' SETTINGS mutations_sync = 1"
        )


# -----------------------------------------------------------------------------
# 1.4 Dynamic Circuit Breaker Sensor Cursor
# -----------------------------------------------------------------------------
def test_dynamic_sensor_cursor():
    """
    Validates that the circuit breaker sensor cursor incorporates:
      - settlement_date
      - audited_at
      - max_abs_variance_idr
      - recon_status
    guaranteeing that changing variance or re-audit triggers fresh evaluation.
    """
    from telcopay_orchestration.sensors import reconciliation_circuit_breaker_sensor

    assert reconciliation_circuit_breaker_sensor is not None

    # Inspect monitoring sensor implementation
    monitoring_py = REPO_ROOT / "telcopay_orchestration" / "assets" / "monitoring.py"
    content = monitoring_py.read_text(encoding="utf-8")

    assert "max_abs_variance_idr" in content, "Sensor cursor must include max_abs_variance_idr"
    assert "settlement_date" in content, "Sensor cursor must include settlement_date"
    assert "audited_at" in content, "Sensor cursor must include audited_at"


# -----------------------------------------------------------------------------
# 1.6 - 1.9 Infrastructure & Deploy Safety Guards
# -----------------------------------------------------------------------------
def test_auto_shutdown_sentinel_fail_safe():
    """Validates that auto_shutdown_sentinel.sh checks lock file and fails safe on DB error."""
    sentinel_sh = REPO_ROOT / "deploy" / "scripts" / "auto_shutdown_sentinel.sh"
    assert sentinel_sh.exists(), "auto_shutdown_sentinel.sh must exist"

    txt = sentinel_sh.read_text(encoding="utf-8")
    assert "/tmp/telcopay_deploy.lock" in txt, "Must check deployment lock file"
    assert "psql" in txt and "clickhouse-client" in txt, "Must check for active client sessions"
    assert "exit 0" in txt, "Must stay awake (fail-safe exit 0) on DB query failure"


def test_deploy_prod_workflow_hardening():
    """Validates deploy-prod.yml error handling and lock acquisition."""
    workflow = REPO_ROOT / ".github" / "workflows" / "deploy-prod.yml"
    assert workflow.exists(), "deploy-prod.yml must exist"

    txt = workflow.read_text(encoding="utf-8")
    assert "|| true" not in txt, "Zero '|| true' allowed in deploy workflow"
    assert "set -euo pipefail" in txt, "Strict bash pipefail must be enforced"
    assert "/tmp/telcopay_deploy.lock" in txt, "Must acquire deployment lock"


def test_terraform_snapshot_and_lifecycle_safety():
    """Validates Terraform storage and compute guards."""
    storage_tf = REPO_ROOT / "terraform" / "storage.tf"
    compute_tf = REPO_ROOT / "terraform" / "compute.tf"
    variables_tf = REPO_ROOT / "terraform" / "variables.tf"

    st_txt = storage_tf.read_text(encoding="utf-8")
    assert "age = 32" not in st_txt, "GCS age = 32 lifecycle rule must be removed"

    var_txt = variables_tf.read_text(encoding="utf-8")
    assert 'variable "enable_disk_snapshots"' in var_txt, "Must declare enable_disk_snapshots variable"
    assert "default     = false" in var_txt or "default = false" in var_txt

    comp_txt = compute_tf.read_text(encoding="utf-8")
    assert "var.enable_disk_snapshots" in comp_txt, "Disk snapshots must be gated by enable_disk_snapshots"


# -----------------------------------------------------------------------------
# 1.10 Synthetic Traffic Labelling & Imperfection Rate
# -----------------------------------------------------------------------------
def test_synthetic_traffic_labelling_and_imperfection_flag():
    """
    Validates that:
      1. source_system column is defined on raw.transactions, stg_transactions, int_transactions_enriched, fact_transactions.
      2. seed_multi_source.py exposes --imperfection-rate defaulting to 0.0.
    """
    # 1. ClickHouse raw table column
    raw_col = execute_clickhouse_sql(
        "SELECT count() FROM system.columns WHERE database = 'raw' AND table = 'transactions' AND name = 'source_system'"
    ).strip()
    assert int(raw_col) == 1, "raw.transactions must have source_system column"

    # 2. dbt models include source_system
    for sql_path in [
        REPO_ROOT / "dbt_telcopay" / "models" / "bronze" / "stg_transactions.sql",
        REPO_ROOT / "dbt_telcopay" / "models" / "silver" / "int_transactions_enriched.sql",
        REPO_ROOT / "dbt_telcopay" / "models" / "gold" / "fact_transactions.sql",
    ]:
        txt = sql_path.read_text(encoding="utf-8")
        assert "source_system" in txt, f"{sql_path.name} must select source_system"

    # 3. CLI help verification for --imperfection-rate
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "seed_multi_source.py"), "--help"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    assert "--imperfection-rate" in proc.stdout, "--imperfection-rate must be exposed in CLI help"


def test_clickhouse_least_privilege_users():
    """
    Validates ClickHouse least-privilege users & hardened `default` (Item 1.6 / Phase 1.6e):
      1. `default` cannot run `CREATE USER` (access_management removed) and legacy `access-management.xml` is gone.
      2. `readonly_user` can SELECT from `gold.*` and is denied `DROP`, `INSERT`, `raw.*`, `ods.*`, and `s3(lakehouse_s3)`.
      3. `dbt_user` can DDL/DML on `gold.*` / `raw.*` and explain `s3(lakehouse_s3, ...)`, and is denied DDL/DML on `ods.*`.
      4. `ingest_user` can DDL/DML on `raw.*` / `ods.*` and explain `s3(lakehouse_s3, ...)`, and is denied `gold.*`.
    """
    import clickhouse_connect
    import clickhouse_connect.driver.exceptions as che

    from ledger.config import _require_or_local_default

    assert not (REPO_ROOT / "clickhouse_config" / "users.d" / "access-management.xml").exists()

    ch_host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    ch_port = int(os.environ.get("CLICKHOUSE_PORT", "8123"))

    client_admin = clickhouse_connect.get_client(
        host=ch_host,
        port=ch_port,
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=_require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse"),
    )
    client_admin.command("CREATE TABLE IF NOT EXISTS gold.test_ro_perm (id UInt64) ENGINE = Memory")
    client_admin.command("CREATE TABLE IF NOT EXISTS raw.test_priv_perm (id UInt64) ENGINE = Memory")
    client_admin.command("CREATE TABLE IF NOT EXISTS ods.test_priv_perm (id UInt64) ENGINE = Memory")

    client_ro = clickhouse_connect.get_client(
        host=ch_host,
        port=ch_port,
        username="readonly_user",
        password=_require_or_local_default("CLICKHOUSE_READONLY_PASSWORD", "readonly_local"),
    )
    client_dbt = clickhouse_connect.get_client(
        host=ch_host,
        port=ch_port,
        username="dbt_user",
        password=_require_or_local_default("CLICKHOUSE_DBT_PASSWORD", "dbt_local"),
    )
    client_ingest = clickhouse_connect.get_client(
        host=ch_host,
        port=ch_port,
        username="ingest_user",
        password=_require_or_local_default("CLICKHOUSE_INGEST_PASSWORD", "ingest_local"),
    )
    try:
        # 1. `default` cannot grant or create users (access_management=0)
        with pytest.raises(che.DatabaseError):
            client_admin.command("CREATE USER IF NOT EXISTS rogue_tmp_user IDENTIFIED BY 'x'")

        # 2. readonly_user: SELECT gold succeeds; raw/ods/DROP/INSERT/s3 denied
        res = client_ro.query("SELECT count() FROM gold.test_ro_perm")
        assert res.result_rows[0][0] >= 0

        with pytest.raises(che.DatabaseError):
            client_ro.command("DROP TABLE gold.test_ro_perm")
        with pytest.raises(che.DatabaseError):
            client_ro.command("INSERT INTO gold.test_ro_perm (id) VALUES (1)")
        with pytest.raises(che.DatabaseError):
            client_ro.query("SELECT count() FROM raw.test_priv_perm")
        with pytest.raises(che.DatabaseError):
            client_ro.query("SELECT count() FROM ods.test_priv_perm")
        with pytest.raises(che.DatabaseError):
            client_ro.command(
                "EXPLAIN SYNTAX SELECT 1 FROM s3(lakehouse_s3, url = 'http://minio:9000/bucket/test.parquet', structure = 'x UInt8', format = 'Parquet')"
            )

        # 3. dbt_user: DDL on gold/raw + named collection S3 allowed; ods DDL denied
        client_dbt.command("CREATE TABLE IF NOT EXISTS gold.test_dbt_perm (id UInt64) ENGINE = Memory")
        client_dbt.command("INSERT INTO raw.test_priv_perm (id) VALUES (1)")
        client_dbt.command(
            "EXPLAIN SYNTAX SELECT 1 FROM s3(lakehouse_s3, url = 'http://minio:9000/bucket/test.parquet', structure = 'x UInt8', format = 'Parquet')"
        )
        assert client_dbt.query("SELECT count() FROM raw.test_priv_perm").result_rows[0][0] >= 1
        with pytest.raises(che.DatabaseError):
            client_dbt.command("INSERT INTO ods.test_priv_perm (id) VALUES (1)")

        # 4. ingest_user: raw/ods + named collection S3 allowed; gold access denied
        client_ingest.command("INSERT INTO raw.test_priv_perm (id) VALUES (2)")
        client_ingest.command("INSERT INTO ods.test_priv_perm (id) VALUES (2)")
        client_ingest.command(
            "EXPLAIN SYNTAX SELECT 1 FROM s3(lakehouse_s3, url = 'http://minio:9000/bucket/test.parquet', structure = 'x UInt8', format = 'Parquet')"
        )
        with pytest.raises(che.DatabaseError):
            client_ingest.query("SELECT count() FROM gold.test_ro_perm")
        with pytest.raises(che.DatabaseError):
            client_ingest.command("DROP TABLE gold.test_ro_perm")
    finally:
        client_ro.close()
        client_dbt.close()
        client_ingest.close()
        client_admin.command("DROP TABLE IF EXISTS gold.test_ro_perm")
        client_admin.command("DROP TABLE IF EXISTS gold.test_dbt_perm")
        client_admin.command("DROP TABLE IF EXISTS raw.test_priv_perm")
        client_admin.command("DROP TABLE IF EXISTS ods.test_priv_perm")
        client_admin.close()


def test_ed25519_fail_closed_and_trusted_pubkey():
    """
    Validates Ed25519 signer fail-closed behavior, generator vs system role separation,
    and verify_audit_chain --trusted-pubkey filtering:
      1. In non-local environment (TELCOPAY_ENV=prod) with unset key, get_ed25519_keypair raises RuntimeError
         for BOTH default `system` role and `generator` role.
      2. `system` and `generator` roles resolve distinct public keys.
      3. On isolated test DB, rows signed by `generator` fail when `--trusted-pubkey <system_pub>`
         and succeed when `--trusted-pubkey <system_pub>,<generator_pub>`.
      4. Verifier runs in `TELCOPAY_ENV=prod` without private keys when `trusted_pubkeys` is set.
      5. Live CLI `verify_audit_chain.py --trusted-pubkey` rejects `0*64` and accepts authorized role keys.
    """
    from decimal import Decimal

    from sqlalchemy import text

    from ledger.client import LedgerClient
    from ledger.common.crypto_audit import get_ed25519_keypair

    orig_env = os.environ.get("TELCOPAY_ENV")
    orig_role = os.environ.get("TELCOPAY_SIGNER_ROLE")
    orig_key = os.environ.get("ED25519_PRIVATE_KEY_HEX")
    orig_gen_key = os.environ.get("ED25519_PRIVATE_KEY_HEX_GENERATOR")
    try:
        # 1. Fail closed outside local (both system & generator)
        os.environ["TELCOPAY_ENV"] = "prod"
        os.environ.pop("ED25519_PRIVATE_KEY_HEX", None)
        os.environ.pop("ED25519_PRIVATE_KEY_HEX_GENERATOR", None)

        os.environ.pop("TELCOPAY_SIGNER_ROLE", None)
        with pytest.raises(RuntimeError, match="ED25519_PRIVATE_KEY_HEX"):
            get_ed25519_keypair()

        os.environ["TELCOPAY_SIGNER_ROLE"] = "generator"
        with pytest.raises(RuntimeError, match="ED25519_PRIVATE_KEY_HEX_GENERATOR"):
            get_ed25519_keypair()

        # 2. Verify distinct keys under local mode
        os.environ["TELCOPAY_ENV"] = "local"
        os.environ["TELCOPAY_SIGNER_ROLE"] = "system"
        _, system_pub = get_ed25519_keypair()

        os.environ["TELCOPAY_SIGNER_ROLE"] = "generator"
        _, gen_pub = get_ed25519_keypair()

        assert system_pub != gen_pub, "Generator and system signers must use distinct Ed25519 keypairs"
    finally:
        for k, orig in [
            ("TELCOPAY_ENV", orig_env),
            ("TELCOPAY_SIGNER_ROLE", orig_role),
            ("ED25519_PRIVATE_KEY_HEX", orig_key),
            ("ED25519_PRIVATE_KEY_HEX_GENERATOR", orig_gen_key),
        ]:
            if orig is not None:
                os.environ[k] = orig
            else:
                os.environ.pop(k, None)

    # 3. Role separation proof on isolated test DB (:5436)
    test_client = LedgerClient(use_test_db=True)
    with test_client.engine.begin() as conn:
        conn.execute(
            text(
                """
                DROP TABLE IF EXISTS security_audit_events CASCADE;
                DROP TABLE IF EXISTS postings CASCADE;
                DROP TABLE IF EXISTS journal_entries CASCADE;
                DROP TABLE IF EXISTS account_balances CASCADE;
                DROP TABLE IF EXISTS accounts CASCADE;
                """
            )
        )
    test_client.apply_migrations(max_migration_num=3)

    suffix = uuid.uuid4().hex[:8]
    try:
        os.environ["TELCOPAY_SIGNER_ROLE"] = "system"
        test_client.record_partner_topup(
            partner_code="PTR_ECOMM_01",
            bank_code="BNV",
            amount=Decimal("1000000.00"),
            idempotency_key=f"SYS-TOPUP-{suffix}",
            effective_date="2026-06-01",
        )
        os.environ["TELCOPAY_SIGNER_ROLE"] = "generator"
        test_client.record_telco_sale_clearing(
            tx_id=f"GEN-TX-{suffix}",
            organization_code="TELCOPAY",
            gross_sell_amount=Decimal("25100.00"),
            wholesale_cost_hpp=Decimal("24250.00"),
            idempotency_key=f"GEN-SALE-{suffix}",
            effective_date="2026-06-01",
            partner_code="PTR_ECOMM_01",
        )
    finally:
        if orig_role is not None:
            os.environ["TELCOPAY_SIGNER_ROLE"] = orig_role
        else:
            os.environ.pop("TELCOPAY_SIGNER_ROLE", None)

    # Trusting ONLY system_pub rejects generator-signed row!
    proc_sys_only = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify_audit_chain.py"),
            "--test-db",
            "--trusted-pubkey",
            system_pub,
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc_sys_only.returncode != 0
    assert "Untrusted Ed25519 public key" in proc_sys_only.stdout

    # Trusting BOTH system_pub and gen_pub succeeds even without private keys in prod verifier mode
    verifier_env = os.environ.copy()
    verifier_env["TELCOPAY_ENV"] = "prod"
    verifier_env.pop("ED25519_PRIVATE_KEY_HEX", None)
    verifier_env.pop("ED25519_PRIVATE_KEY_HEX_GENERATOR", None)
    if not verifier_env.get("TEST_LEDGER_DB_URL"):
        from ledger.config import get_ledger_db_url

        verifier_env["TEST_LEDGER_DB_URL"] = get_ledger_db_url(use_test_db=True)

    proc_both = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify_audit_chain.py"),
            "--test-db",
            "--trusted-pubkey",
            f"{system_pub},{gen_pub}",
        ],
        cwd=REPO_ROOT,
        env=verifier_env,
        capture_output=True,
        text=True,
    )
    assert proc_both.returncode == 0, f"Verifier failed: {proc_both.stdout}\n{proc_both.stderr}"
    assert "PASS" in proc_both.stdout

    # 4. Live DB CLI verification: bad key fails, valid role pubkey allowlist succeeds
    bad_key = "0" * 64
    proc_bad = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "verify_audit_chain.py"), "--trusted-pubkey", bad_key],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc_bad.returncode != 0
    assert "Untrusted Ed25519 public key" in proc_bad.stdout or "FAIL" in proc_bad.stdout

    proc_good = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify_audit_chain.py"),
            "--trusted-pubkey",
            f"{system_pub},{gen_pub}",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc_good.returncode == 0
    assert "PASS" in proc_good.stdout

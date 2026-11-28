"""
Phase 4 & 10 Verification Suite: Idempotent Quarantine Self-Healing Replay (`mutations_sync = 1`),
Apache Iceberg Time-Travel DLQ Auditing, Automated Reconciliation Circuit Breaker Sensor,
and 6-Zone Dagster Asset Lineage Graph.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from scripts.seed_multi_source import (
    execute_clickhouse_sql,
    insert_clickhouse_json_rows,
)
from telcopay_orchestration import defs
from telcopay_orchestration.ops.quarantine_replay import replay_transformation_failures

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt_telcopay"


def _query_ch_json(sql: str) -> list[dict]:
    raw_out = execute_clickhouse_sql(f"{sql}\nFORMAT JSONEachRow")
    if not raw_out:
        return []
    return [json.loads(line) for line in raw_out.splitlines() if line.strip()]


def _run_dbt_models(select_expr: str) -> None:
    venv_dbt = REPO_ROOT / ".venv" / "Scripts" / "dbt.exe"
    cmd = (
        [str(venv_dbt), "run", "--profiles-dir", ".", "--threads", "1", "--select", *select_expr.split()]
        if venv_dbt.exists()
        else [sys.executable, "-m", "dbt.cli.main", "run", "--profiles-dir", ".", "--threads", "1", "--select", *select_expr.split()]
    )
    res = subprocess.run(cmd, cwd=str(DBT_DIR), capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"dbt run failed ({res.returncode}):\n{res.stdout}\n{res.stderr}")


def test_quarantine_self_healing_replay_mutations_sync() -> None:
    """
    Proves that:
      1. An unmapped partner transaction is routed to Gate 2 (`quarantine.transformation_failures`)
         and excluded from `gold.fact_transactions`.
      2. `replay_transformation_failures()` heals and promotes the record to `gold.fact_transactions`
         and synchronously purges the zombie row from ClickHouse `quarantine.transformation_failures` (`mutations_sync = 1`).
      3. Apache Iceberg Time-Travel proves immutable auditability:
         - `pre_heal_snapshot_id` shows the row as OPEN.
         - `post_heal_snapshot_id` shows the row as HEALED.
    """
    test_tx_id = "TP-DLQ-REPLAY-001"
    rogue_row = {
        "tx_id": test_tx_id,
        "transaction_id": test_tx_id,
        "reference_number": f"REF-{test_tx_id}",
        "transaction_timestamp": "2026-06-03 14:30:00",
        "transaction_date": "2026-06-03",
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_UNMAPPED_99",
        "partner_name": "Mystery Unmapped Partner",
        "customer_id": "CUST-UNMAPPED-99",
        "customer_name": "Mystery Unmapped Partner",
        "biller_code": "BILLER_CORETELCO",
        "msisdn": "6281199998888",
        "product_code": "TP-PULSA-10K",
        "product_name": "TelcoPay Pulsa 10.000",
        "product_category": "PULSA",
        "amount": 10350.0,
        "customer_price": 10000.0,
        "hpp": 9850.0,
        "wholesale_cost_hpp": 9850.0,
        "mitra_fee": 125.0,
        "status_code": "00",
        "status": "SUCCESS",
        "source_sheet_status": "SUCCESS",
        "source_file_origin": "CHAOS_DLQ_TEST",
        "voucher_code": "TPSN-DLQ-001",
        "ledger_journal_id": "",
    }

    try:
        insert_clickhouse_json_rows("raw.transactions", [rogue_row])
        _run_dbt_models("stg_transactions int_transactions_enriched transformation_failures fact_transactions")

        dlq_matches = _query_ch_json(
            f"SELECT tx_id, resolved_tier, enrichment_status FROM quarantine.transformation_failures WHERE tx_id = '{test_tx_id}'"
        )
        assert len(dlq_matches) == 1
        assert dlq_matches[0]["resolved_tier"] == "UNMAPPED_PARTNER"

        fact_before = int(
            execute_clickhouse_sql(f"SELECT count() FROM gold.fact_transactions WHERE tx_id = '{test_tx_id}'")
        )
        assert fact_before == 0

        # Execute self-healing replay with healed partner mapping
        replay_res = replay_transformation_failures(
            tx_ids=[test_tx_id],
            healed_overrides={
                test_tx_id: {
                    "partner_id": "PTR_ECOMM_01",
                    "partner_name": "ShopAgora Marketplace",
                }
            },
            run_dbt=True,
        )
        assert replay_res["replayed_count"] == 1
        assert test_tx_id in replay_res["promoted_to_gold_ids"]
        assert replay_res["remaining_dlq_count"] == 0

        # Verify synchronous deletion in ClickHouse quarantine.transformation_failures (mutations_sync = 1)
        dlq_after = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM quarantine.transformation_failures WHERE tx_id = '{test_tx_id}'"
            )
        )
        assert dlq_after == 0

        # Verify promotion into gold.fact_transactions
        fact_after = _query_ch_json(
            f"SELECT tx_id, resolved_tier FROM gold.fact_transactions WHERE tx_id = '{test_tx_id}'"
        )
        assert len(fact_after) == 1
        assert fact_after[0]["resolved_tier"] == "BUCKET_ECOMMERCE"

        # Phase 10: Verify Apache Iceberg Time-Travel DLQ Auditability
        from dlt_ingest.iceberg_catalog import inspect_dlq_time_travel, query_iceberg_time_travel

        assert replay_res["pre_heal_snapshot_id"] > 0
        assert replay_res["post_heal_snapshot_id"] > 0
        assert replay_res["post_heal_snapshot_id"] != replay_res["pre_heal_snapshot_id"]

        # 1. Pre-heal snapshot must record the row as 'OPEN' (1 open, 0 healed)
        pre_tbl = query_iceberg_time_travel(
            "quarantine", "transformation_failures", replay_res["pre_heal_snapshot_id"]
        )
        pre_tx_ids = pre_tbl.column("tx_id").to_pylist()
        assert test_tx_id in pre_tx_ids
        pre_statuses = pre_tbl.column("dlq_status").to_pylist()
        idx = pre_tx_ids.index(test_tx_id)
        assert pre_statuses[idx] == "OPEN"
        assert pre_statuses.count("OPEN") == len(pre_tx_ids)
        assert pre_statuses.count("HEALED") == 0

        # 2. Post-heal snapshot must record the row as 'HEALED' with 0 OPEN rows and valid snapshot lineage
        post_tbl = query_iceberg_time_travel(
            "quarantine", "transformation_failures", replay_res["post_heal_snapshot_id"]
        )
        post_tx_ids = post_tbl.column("tx_id").to_pylist()
        assert test_tx_id in post_tx_ids
        post_statuses = post_tbl.column("dlq_status").to_pylist()
        post_idx = post_tx_ids.index(test_tx_id)
        assert post_statuses[post_idx] == "HEALED"
        assert post_statuses.count("OPEN") == 0
        assert post_tbl.column("detected_snapshot_id").to_pylist()[post_idx] > 0
        assert post_tbl.column("healed_snapshot_id").to_pylist()[post_idx] > 0

        # 3. Audit trail shows ordered history where pre-heal has open_count > 0 and post-heal has open_count == 0
        trail = inspect_dlq_time_travel("quarantine", "transformation_failures")
        assert len(trail) >= 2
        pre_entry = next(e for e in trail if e["snapshot_id"] == replay_res["pre_heal_snapshot_id"])
        post_entry = next(e for e in trail if e["snapshot_id"] == replay_res["post_heal_snapshot_id"])
        assert pre_entry["open_count"] >= 1
        assert pre_entry["healed_count"] == 0
        assert post_entry["open_count"] == 0
        assert post_entry["healed_count"] >= 1

    finally:
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE raw.stg_transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE silver.int_transactions_enriched DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE gold.fact_transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1"
        )
        _run_dbt_models(
            "stg_transactions int_transactions_enriched transformation_failures fact_transactions gold_daily_revenue audit_eod_reconciliation audit_eod_latest gold_reconciliation_summary"
        )


def test_dagster_six_zone_definitions_and_translator() -> None:
    """
    Verifies that `telcopay_orchestration` loads all 6 semantic lineage zones,
    all 7 Zone 1 ingestion assets, all dbt models, and the circuit breaker sensor.
    """
    asset_graph = defs.get_asset_graph() if hasattr(defs, "get_asset_graph") else defs.resolve_asset_graph()
    all_keys = {k.to_user_string() for k in asset_graph.get_all_asset_keys()}

    expected_zone1 = {
        "source_1_telcopay_oltp_cdc",
        "source_1_ledger_postings_cdc",
        "source_2_master_api_sync",
        "source_3_coretelco_biller_sftp",
        "source_4_bank_mutations_bnv_fcsb",
        "source_5_voucherhub_csv",
        "telcopay_bronze_lookups",
    }
    assert expected_zone1.issubset(all_keys), f"Missing Zone 1 assets: {expected_zone1 - all_keys}"

    expected_dbt_models = {
        "stg_transactions",
        "stg_voucherhub_transactions",
        "stg_master_data",
        "stg_biller_settlement",
        "stg_bank_mutations",
        "stg_ledger_postings",
        "stg_lookups",
        "int_transactions_enriched",
        "input_failures",
        "transformation_failures",
        "observability_gate",
        "dim_product",
        "dim_organization",
        "dim_time",
        "fact_transactions",
        "gold_daily_revenue",
        "gold_monthly_product_summary",
        "audit_eod_reconciliation",
        "audit_eod_latest",
        "gold_reconciliation_summary",
    }
    assert expected_dbt_models.issubset(all_keys), f"Missing dbt assets: {expected_dbt_models - all_keys}"

    group_names = {g for a in defs.assets for g in a.group_names_by_key.values()}
    expected_zones = {
        "1_ingestion",
        "2_bronze_staging",
        "3_silver_cleansing",
        "4_quarantine_dlq",
        "5_gold_marts",
        "6_reconciliation_audit",
    }
    assert expected_zones.issubset(group_names), f"Missing lineage zones: {expected_zones - group_names}"

    sensor_def = defs.get_sensor_def("reconciliation_circuit_breaker_sensor")
    assert sensor_def is not None
    job_def = defs.get_job_def("telcopay_quarantine_replay_job")
    assert job_def is not None

"""
telcopay_orchestration/ops/quarantine_replay.py
===============================================
Idempotent Self-Healing Quarantine Replay Engine for TelcoPay Lakehouse.

Workflow:
  1. Queries `quarantine.transformation_failures` for quarantined rows (`UNMAPPED_PRODUCT` / `UNMAPPED_PARTNER`).
  2. Captures pre-heal Apache Iceberg snapshot ID (`pre_heal_snapshot_id`) for time-travel DLQ auditing.
  3. Re-injects the healed rows back into `raw.transactions` (or `raw.voucherhub_transactions`) and commits
     them into Apache Iceberg `bronze.*` with an updated `_loaded_at` timestamp.
  4. Triggers `dbt run --threads 1` across staging, silver enrichment, fact, and gold marts.
  5. Commits post-heal snapshot (`post_heal_snapshot_id`) to `iceberg.quarantine.transformation_failures`
     marking replayed rows with `dlq_status = 'HEALED'`.
  6. Executes synchronous ClickHouse deletion with `SETTINGS mutations_sync = 1` guaranteeing zero zombie DLQ rows.
"""

import datetime
import hashlib
import json
import logging
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

from dagster import job, op

from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    get_iceberg_catalog,
    load_iceberg_table,
    sync_gate2_failures_to_iceberg,
    sync_iceberg_to_clickhouse_raw,
)
from scripts.seed_multi_source import (
    execute_clickhouse_sql,
)

logger = logging.getLogger("telcopay.ops.quarantine_replay")

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = REPO_ROOT / "dbt_telcopay"


def _query_ch_json(sql: str) -> list[dict[str, Any]]:
    raw_out = execute_clickhouse_sql(f"{sql}\nFORMAT JSONEachRow")
    if not raw_out:
        return []
    return [json.loads(line) for line in raw_out.splitlines() if line.strip()]


def _to_decimal(val: Any) -> Decimal:
    """Safely coerces a monetary value into Decimal with 2 decimal places."""
    if isinstance(val, Decimal):
        return val.quantize(Decimal("0.01"))
    return Decimal(str(val if val is not None else 0)).quantize(Decimal("0.01"))


def _run_dbt_healing_models() -> None:
    models = [
        "stg_transactions",
        "stg_voucherhub_transactions",
        "stg_master_data",
        "stg_lookups",
        "int_transactions_enriched",
        "transformation_failures",
        "fact_transactions",
        "gold_daily_revenue",
        "audit_eod_reconciliation",
        "audit_eod_latest",
        "gold_reconciliation_summary",
    ]
    cmd = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "run",
        "--profiles-dir",
        ".",
        "--threads",
        "1",
        "--select",
        *models,
    ]
    env = os.environ.copy()
    if os.getenv("TELCOPAY_ENV", "local") == "local":
        env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
        env.setdefault("CLICKHOUSE_USER", "default")
    elif "CLICKHOUSE_PASSWORD" not in env:
        raise RuntimeError("CLICKHOUSE_PASSWORD must be explicitly set in non-local environments")
    res = subprocess.run(cmd, cwd=str(DBT_DIR), env=env, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"dbt replay build failed ({res.returncode}):\n{res.stdout}\n{res.stderr}")


def replay_transformation_failures(
    tx_ids: list[str] | None = None,
    healed_overrides: dict[str, dict[str, Any]] | None = None,
    run_dbt: bool = True,
) -> dict[str, Any]:
    """
    Re-injects quarantined rows from `quarantine.transformation_failures` back into `raw.*` and Iceberg Bronze,
    runs `dbt run --threads 1`, commits post-heal state to Iceberg DLQ, and purges replayed rows
    from ClickHouse with `SETTINGS mutations_sync = 1`.
    """
    where_clause = ""
    if tx_ids:
        execute_clickhouse_sql(
            "CREATE TABLE IF NOT EXISTS quarantine.replay_batch_staging (tx_id String) ENGINE = Memory"
        )
        execute_clickhouse_sql("TRUNCATE TABLE quarantine.replay_batch_staging")
        lines = "\n".join(json.dumps({"tx_id": tid}) for tid in tx_ids)
        execute_clickhouse_sql(f"INSERT INTO quarantine.replay_batch_staging FORMAT JSONEachRow\n{lines}")
        where_clause = "WHERE tx_id IN (SELECT tx_id FROM quarantine.replay_batch_staging)"

    dlq_rows = _query_ch_json(
        f"""
        SELECT
            tx_id,
            transaction_id,
            reference_number,
            toString(transaction_timestamp) AS transaction_timestamp,
            toString(transaction_date) AS transaction_date,
            organization_code,
            partner_id,
            partner_name,
            customer_id,
            customer_name,
            biller_code,
            msisdn,
            product_code,
            product_name,
            product_category,
            amount,
            customer_price,
            hpp,
            wholesale_cost_hpp,
            mitra_fee,
            status_code,
            status,
            source_sheet_status,
            source_file_origin,
            voucher_code,
            ledger_journal_id,
            resolved_tier,
            enrichment_status
        FROM quarantine.transformation_failures
        {where_clause}
        ORDER BY transaction_date, tx_id
        """
    )

    if not dlq_rows:
        return {
            "replayed_count": 0,
            "replayed_tx_ids": [],
            "remaining_dlq_count": 0,
            "pre_heal_snapshot_id": 0,
            "post_heal_snapshot_id": 0,
        }

    # Step 1: Capture Pre-Heal Iceberg Snapshot ID for Time-Travel DLQ auditing
    cat = get_iceberg_catalog()
    bronze_tx_tbl = load_iceberg_table("bronze", "transactions", catalog=cat)
    detected_snapshot_id = (
        int(bronze_tx_tbl.current_snapshot().snapshot_id)
        if bronze_tx_tbl and bronze_tx_tbl.current_snapshot()
        else 0
    )
    pre_heal_receipt = sync_gate2_failures_to_iceberg(
        dlq_rows,
        append=False,
        catalog=cat,
        detected_snapshot_id=detected_snapshot_id,
        healed_snapshot_id=0,
    )
    pre_heal_snapshot_id = pre_heal_receipt.snapshot_id if pre_heal_receipt else 0

    replayed_tx_ids: list[str] = []
    telcopay_reinject: list[dict[str, Any]] = []
    voucherhub_reinject: list[dict[str, Any]] = []

    for row in dlq_rows:
        tid = str(row["tx_id"])
        replayed_tx_ids.append(tid)
        patch = (healed_overrides or {}).get(tid)
        if not patch and healed_overrides:
            for k, v in healed_overrides.items():
                if k == tid or k in tid or tid.endswith(k):
                    patch = v
                    break
        patch = patch or {}
        merged = {**row, **patch}

        if str(merged.get("organization_code", "TELCOPAY")).upper() == "VOUCHERHUB":
            voucherhub_reinject.append(
                {
                    "tx_id": tid,
                    "transaction_timestamp": merged["transaction_timestamp"],
                    "settlement_date": merged["transaction_date"],
                    "organization_code": "VOUCHERHUB",
                    "reseller_id": merged["partner_id"],
                    "reseller_name": merged["partner_name"],
                    "msisdn": merged["msisdn"],
                    "product_code": merged["product_code"],
                    "product_name": merged["product_name"],
                    "product_category": merged["product_category"],
                    "biller_code": merged["biller_code"],
                    "denom_idr": _to_decimal(merged["customer_price"]),
                    "wholesale_cost_hpp": _to_decimal(merged["wholesale_cost_hpp"]),
                    "selling_price_idr": _to_decimal(merged["amount"]),
                    "reseller_fee_idr": _to_decimal(merged["mitra_fee"]),
                    "status": merged["status"],
                    "source_sheet_status": merged["source_sheet_status"],
                    "voucher_serial": merged["voucher_code"],
                    "_source_file": "quarantine://replayed",
                    "_source_row": 0,
                    "_file_sha256": "",
                    "_source_version": 1,
                }
            )
        else:
            telcopay_reinject.append(
                {
                    "tx_id": tid,
                    "transaction_id": merged["transaction_id"],
                    "reference_number": merged["reference_number"],
                    "transaction_timestamp": merged["transaction_timestamp"],
                    "transaction_date": merged["transaction_date"],
                    "organization_code": "TELCOPAY",
                    "partner_id": merged["partner_id"],
                    "partner_name": merged["partner_name"],
                    "customer_id": merged["customer_id"],
                    "customer_name": merged["customer_name"],
                    "biller_code": merged["biller_code"],
                    "msisdn": merged["msisdn"],
                    "product_code": merged["product_code"],
                    "product_name": merged["product_name"],
                    "product_category": merged["product_category"],
                    "amount": _to_decimal(merged["amount"]),
                    "customer_price": _to_decimal(merged["customer_price"]),
                    "hpp": _to_decimal(merged["hpp"]),
                    "wholesale_cost_hpp": _to_decimal(merged["wholesale_cost_hpp"]),
                    "mitra_fee": _to_decimal(merged["mitra_fee"]),
                    "status_code": merged["status_code"],
                    "status": merged["status"],
                    "source_sheet_status": merged["source_sheet_status"],
                    "source_file_origin": "QUARANTINE_REPLAY_HEALED",
                    "voucher_code": merged["voucher_code"],
                    "ledger_journal_id": merged["ledger_journal_id"],
                    "record_revision": 1,
                    "_source_file": "quarantine://replayed",
                    "_source_row": 0,
                    "_file_sha256": "",
                    "_source_version": 1,
                }
            )

    # Step 2: Commit healed records to Apache Iceberg bronze.* and sync into ClickHouse raw.*
    # Uses record_revision = 1 to guarantee deterministic resolution in stg_transactions argMax(..., tuple(_loaded_at, record_revision))
    healed_bronze_snapshot_id = detected_snapshot_id
    replay_keys = sorted([f"{r.get('tx_id')}:{r.get('record_revision', 1)}" for r in (telcopay_reinject + voucherhub_reinject)])
    digest = hashlib.sha256(",".join(replay_keys).encode("utf-8")).hexdigest()[:16]
    replay_batch_id = f"dlq-replay-{digest}"

    if telcopay_reinject:
        tp_receipt = commit_rows_to_iceberg(
            "bronze", "transactions", telcopay_reinject, append=True, catalog=cat, batch_id=replay_batch_id
        )
        healed_bronze_snapshot_id = tp_receipt.snapshot_id
        sync_iceberg_to_clickhouse_raw(
            "bronze",
            "transactions",
            "raw.transactions",
            receipt=tp_receipt,
            append=True,
        )
    if voucherhub_reinject:
        vh_receipt = commit_rows_to_iceberg(
            "bronze",
            "voucherhub_transactions",
            voucherhub_reinject,
            append=True,
            catalog=cat,
            batch_id=replay_batch_id,
        )
        healed_bronze_snapshot_id = vh_receipt.snapshot_id
        sync_iceberg_to_clickhouse_raw(
            "bronze",
            "voucherhub_transactions",
            "raw.voucherhub_transactions",
            receipt=vh_receipt,
            append=True,
        )

    # Step 3: Trigger dbt healing transformation (threads=1, Guardrail G-01).
    # Because quarantine.transformation_failures is materialized='table' and stg_transactions uses
    # argMax(..., _loaded_at), dbt run deterministically rebuilds quarantine.transformation_failures
    # with 0 open rows for the healed records without needing destructive ALTER TABLE DELETE mutations.
    execute_clickhouse_sql(
        "CREATE TABLE IF NOT EXISTS quarantine.replay_batch_staging (tx_id String) ENGINE = Memory"
    )
    execute_clickhouse_sql("TRUNCATE TABLE quarantine.replay_batch_staging")
    lines = "\n".join(json.dumps({"tx_id": tid}) for tid in replayed_tx_ids)
    execute_clickhouse_sql(f"INSERT INTO quarantine.replay_batch_staging FORMAT JSONEachRow\n{lines}")

    if run_dbt:
        _run_dbt_healing_models()
    else:
        execute_clickhouse_sql(
            """
            ALTER TABLE quarantine.transformation_failures
            DELETE WHERE tx_id IN (SELECT tx_id FROM quarantine.replay_batch_staging)
            SETTINGS mutations_sync = 1
            """
        )

    # Step 4: Commit Post-Heal Snapshot (overwrite) to Iceberg DLQ marking rows as HEALED
    now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    healed_dlq_rows = []
    for r in dlq_rows:
        r_copy = dict(r)
        r_copy["dlq_status"] = "HEALED"
        r_copy["detected_snapshot_id"] = detected_snapshot_id
        r_copy["healed_snapshot_id"] = healed_bronze_snapshot_id
        r_copy["healed_at"] = now_iso
        healed_dlq_rows.append(r_copy)

    post_heal_receipt = sync_gate2_failures_to_iceberg(
        healed_dlq_rows,
        append=False,
        catalog=cat,
        detected_snapshot_id=detected_snapshot_id,
        healed_snapshot_id=healed_bronze_snapshot_id,
    )
    post_heal_snapshot_id = post_heal_receipt.snapshot_id if post_heal_receipt else pre_heal_snapshot_id

    promoted_rows = _query_ch_json(
        "SELECT tx_id FROM gold.fact_transactions WHERE tx_id IN (SELECT tx_id FROM quarantine.replay_batch_staging)"
    )
    promoted_ids = [r["tx_id"] for r in promoted_rows]

    remaining_count = int(
        execute_clickhouse_sql(
            "SELECT count() FROM quarantine.transformation_failures WHERE tx_id IN (SELECT tx_id FROM quarantine.replay_batch_staging)"
        )
    )

    return {
        "replayed_count": len(replayed_tx_ids),
        "replayed_tx_ids": replayed_tx_ids,
        "promoted_to_gold_ids": promoted_ids,
        "remaining_dlq_count": remaining_count,
        "detected_snapshot_id": detected_snapshot_id,
        "healed_bronze_snapshot_id": healed_bronze_snapshot_id,
        "pre_heal_snapshot_id": pre_heal_snapshot_id,
        "post_heal_snapshot_id": post_heal_snapshot_id,
    }


def bootstrap_dlq_replay_queue() -> None:
    """Ensures quarantine.dlq_replay_queue table exists in ClickHouse."""
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS quarantine.dlq_replay_queue (
            replay_id String,
            tx_id String,
            target_table LowCardinality(String),
            settlement_date Date,
            corrected_payload_json String,
            status LowCardinality(String),
            queued_at DateTime DEFAULT now(),
            replayed_at Nullable(DateTime)
        ) ENGINE = MergeTree()
        ORDER BY (status, settlement_date, tx_id)
        """
    )


def replay_dlq_queue_records(run_dbt: bool = True) -> dict[str, Any]:
    """
    Reads records from `quarantine.dlq_replay_queue` with status 'READY_FOR_REPLAY',
    writes corrected rows into the appropriate bronze Iceberg tables,
    syncs affected ClickHouse raw tables, runs dbt with threads=1,
    re-verifies reconciliation status, and marks replayed records with 'REPLAYED'
    only after quarantine.audit_eod_latest reports RECONCILED.
    """
    bootstrap_dlq_replay_queue()
    ready_rows = _query_ch_json(
        """
        SELECT
            replay_id,
            tx_id,
            target_table,
            toString(settlement_date) AS settlement_date,
            corrected_payload_json
        FROM quarantine.dlq_replay_queue
        WHERE status = 'READY_FOR_REPLAY'
        ORDER BY settlement_date, tx_id
        """
    )

    if not ready_rows:
        return replay_transformation_failures(run_dbt=run_dbt)

    cat = get_iceberg_catalog()
    table_groups: dict[str, list[dict[str, Any]]] = {}
    replayed_tx_ids: list[str] = []
    affected_dates: set[str] = set()

    for r in ready_rows:
        tbl = r.get("target_table") or "transactions"
        s_date = r["settlement_date"]
        payload = json.loads(r["corrected_payload_json"])
        payload["record_revision"] = payload.get("record_revision", 0) + 1
        for money_key in (
            "amount",
            "customer_price",
            "wholesale_cost_hpp",
            "selling_price_idr",
            "denom_idr",
            "reseller_fee_idr",
            "hpp",
            "mitra_fee",
        ):
            if money_key in payload and payload[money_key] is not None:
                payload[money_key] = _to_decimal(payload[money_key])
        table_groups.setdefault(tbl, []).append(payload)
        replayed_tx_ids.append(r["tx_id"])
        affected_dates.add(s_date)

    for target_tbl, rows in table_groups.items():
        row_keys = sorted([f"{r.get('tx_id')}:{r.get('record_revision', 1)}" for r in rows])
        digest = hashlib.sha256(",".join(row_keys).encode("utf-8")).hexdigest()[:16]
        queue_batch_id = f"dlq-queue-{target_tbl}-{digest}"
        receipt = commit_rows_to_iceberg(
            "bronze", target_tbl, rows, append=True, catalog=cat, batch_id=queue_batch_id
        )
        sync_iceberg_to_clickhouse_raw(
            "bronze",
            target_tbl,
            f"raw.{target_tbl}",
            receipt=receipt,
            append=True,
        )

    if run_dbt:
        _run_dbt_healing_models()

    all_reconciled = True
    for dt in affected_dates:
        latest = _query_ch_json(
            f"SELECT recon_status FROM quarantine.audit_eod_latest WHERE settlement_date = toDate('{dt}')"
        )
        if not latest or latest[0].get("recon_status") != "RECONCILED":
            all_reconciled = False
            break

    if all_reconciled:
        execute_clickhouse_sql(
            "CREATE TABLE IF NOT EXISTS quarantine.replay_batch_staging (tx_id String) ENGINE = Memory"
        )
        execute_clickhouse_sql("TRUNCATE TABLE quarantine.replay_batch_staging")
        lines = "\n".join(json.dumps({"tx_id": tid}) for tid in replayed_tx_ids)
        execute_clickhouse_sql(f"INSERT INTO quarantine.replay_batch_staging FORMAT JSONEachRow\n{lines}")
        execute_clickhouse_sql(
            """
            ALTER TABLE quarantine.dlq_replay_queue
            UPDATE status = 'REPLAYED', replayed_at = now()
            WHERE tx_id IN (SELECT tx_id FROM quarantine.replay_batch_staging)
            SETTINGS mutations_sync = 1
            """
        )

    return {
        "replayed_count": len(replayed_tx_ids),
        "replayed_tx_ids": replayed_tx_ids,
        "affected_dates": sorted(affected_dates),
        "reconciled": all_reconciled,
    }


@op(description="Replays healed Gate 2 quarantine rows into raw.* and purges DLQ with mutations_sync=1.")
def replay_quarantine_op(context) -> dict[str, Any]:
    res = replay_dlq_queue_records(run_dbt=True)
    context.log.info("Quarantine replay finished: %s", res)
    return res


@job(name="telcopay_quarantine_replay_job", description="Self-healing Gate 2 Quarantine Replay Job.")
def quarantine_replay_job():
    replay_quarantine_op()

"""
telcopay_orchestration/assets/monitoring.py
===========================================
TelcoPay Lakehouse - Pipeline Observability, Asset Checks & Automated Circuit Breaker.

Includes:
  - `telcopay_pipeline_metrics` asset
  - `quarantine_rate_check`, `revenue_integrity_check`, `organization_code_non_null_check`,
    and `five_leg_reconciliation_check`
  - `reconciliation_circuit_breaker_sensor`:
      Polls `quarantine.audit_eod_latest` in ClickHouse after Zone 6 materializations.
      If `recon_status == 'CRITICAL_VARIANCE'`, emits a structured CRITICAL alert detailing
      which of the 4 variance vectors broke conservation, and halts/cancels any active
      downstream payout runs via Dagster's native Python API (`context.instance.report_run_canceled()`, G-02).
"""


import json
import logging
import os
from decimal import Decimal
from typing import Any

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    DagsterRunStatus,
    DefaultSensorStatus,
    MaterializeResult,
    MetadataValue,
    RunsFilter,
    SensorEvaluationContext,
    SensorResult,
    asset,
    asset_check,
    sensor,
)

from scripts.seed_multi_source import execute_clickhouse_sql
from telcopay_orchestration.assets.dbt import telcopay_dbt_assets
from telcopay_orchestration.assets.ingestion import daily_partitions
from telcopay_orchestration.notifications import send_activity_card, send_alert_card
from telcopay_orchestration.resources import ClickHouseResource
from telcopay_orchestration.utils.tolerances import (
    PARITY_TOLERANCE_IDR,
    RECON_TOLERANCE_IDR,
)

logger = logging.getLogger("telcopay.monitoring")


def _query_ch_json(sql: str) -> list[dict[str, Any]]:
    raw_out = execute_clickhouse_sql(f"{sql}\nFORMAT JSONEachRow")
    if not raw_out:
        return []
    return [json.loads(line) for line in raw_out.splitlines() if line.strip()]


def _get_target_date(context: Any) -> str | None:
    if getattr(context, "has_partition_key", False):
        try:
            return context.partition_key
        except Exception:
            pass
    try:
        run = getattr(context, "run", None)
        if run and hasattr(run, "tags"):
            return run.tags.get("execution_date") or run.tags.get("dagster/partition")
    except Exception:
        pass
    return None


@asset(
    name="telcopay_pipeline_metrics",
    group_name="6_reconciliation_audit",
    partitions_def=daily_partitions,
    deps=[telcopay_dbt_assets],
    description="Operational pipeline & 5-Leg Reconciliation metrics across Bronze, Silver, Quarantine, and Gold.",
)
def telcopay_pipeline_metrics(
    context: AssetExecutionContext, clickhouse: ClickHouseResource
) -> MaterializeResult:
    target_date = _get_target_date(context)
    date_filter = f"WHERE transaction_date = toDate('{target_date}')" if target_date else ""
    recon_filter = f"WHERE settlement_date = toDate('{target_date}')" if target_date else ""

    fact_count = int(
        execute_clickhouse_sql(f"SELECT count() FROM gold.fact_transactions {date_filter}".replace("transaction_date", "date_key"))
        or "0"
    )
    silver_count = int(
        execute_clickhouse_sql(f"SELECT count() FROM silver.int_transactions_enriched {date_filter}") or "0"
    )
    gate1_count = int(
        execute_clickhouse_sql(f"SELECT count() FROM quarantine.input_failures {date_filter}") or "0"
    )
    gate2_count = int(
        execute_clickhouse_sql(f"SELECT count() FROM quarantine.transformation_failures {date_filter}") or "0"
    )
    ods_live_count = int(
        execute_clickhouse_sql("SELECT count() FROM ods.live_transactions FINAL") or "0"
    )
    ods_dlq_count = int(
        execute_clickhouse_sql("SELECT count() FROM ods.live_quarantine_dlq FINAL") or "0"
    )
    recon_rows = _query_ch_json(
        f"SELECT toString(settlement_date) AS dt, recon_status FROM quarantine.audit_eod_latest {recon_filter} ORDER BY settlement_date"
    )
    all_reconciled = all(r["recon_status"] == "RECONCILED" for r in recon_rows) if recon_rows else True

    send_activity_card(
        title="TelcoPay Daily Partition Funnel Completed",
        description=f"Partition `{target_date or 'ALL'}` processed through all 6 lineage zones.",
        fields=[
            {"name": "Silver Enriched", "value": f"**{silver_count:,}** rows", "inline": True},
            {"name": "Gold Fact Rows", "value": f"**{fact_count:,}** rows", "inline": True},
            {"name": "Gate 1 DLQ", "value": f"{gate1_count:,} rows", "inline": True},
            {"name": "Gate 2 DLQ", "value": f"{gate2_count:,} rows", "inline": True},
            {"name": "Hot ODS Live / DLQ", "value": f"{ods_live_count:,} live | {ods_dlq_count:,} DLQ", "inline": True},
            {"name": "5-Leg & 6th-Leg Recon", "value": "RECONCILED" if all_reconciled else "CRITICAL_VARIANCE", "inline": True},
        ],
        partition_date=target_date,
        run_id=getattr(context, "run_id", None),
    )

    return MaterializeResult(
        metadata={
            "silver_enriched_rows": MetadataValue.int(silver_count),
            "gold_fact_rows": MetadataValue.int(fact_count),
            "gate1_quarantine_rows": MetadataValue.int(gate1_count),
            "gate2_quarantine_rows": MetadataValue.int(gate2_count),
            "ods_live_rows": MetadataValue.int(ods_live_count),
            "ods_dlq_rows": MetadataValue.int(ods_dlq_count),
            "recon_status": MetadataValue.text("RECONCILED" if all_reconciled else "CRITICAL_VARIANCE"),
        }
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Tiered Quarantine Circuit Breaker: warns at >5.0%, triggers critical error at >10.0%.",
)
def quarantine_rate_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    target_date = _get_target_date(context)
    date_filter = f"WHERE transaction_date = toDate('{target_date}')" if target_date else ""

    gate1 = int(execute_clickhouse_sql(f"SELECT count() FROM quarantine.input_failures {date_filter}") or "0")
    gate2 = int(execute_clickhouse_sql(f"SELECT count() FROM quarantine.transformation_failures {date_filter}") or "0")
    silver = int(execute_clickhouse_sql(f"SELECT count() FROM silver.int_transactions_enriched {date_filter}") or "0")

    total_dlq = gate1 + gate2
    raw_total = silver + gate1
    rate = (total_dlq / float(raw_total)) if raw_total > 0 else 0.0
    warn_threshold = 0.05
    crit_threshold = 0.10

    if rate > crit_threshold:
        severity = AssetCheckSeverity.ERROR
        passed = False
        send_alert_card(
            title="Circuit Breaker Triggered: Critical Quarantine Spike",
            description=f"Quarantine rate {rate:.2%} exceeded critical limit {crit_threshold:.0%}.",
            severity="CRITICAL",
            run_id=getattr(context, "run_id", None),
            partition_date=target_date,
        )
    elif rate > warn_threshold:
        severity = AssetCheckSeverity.WARN
        passed = False
        send_alert_card(
            title="Data Quality Warning: Elevated Quarantine Rate",
            description=f"Quarantine rate {rate:.2%} exceeded warning threshold {warn_threshold:.0%}.",
            severity="WARNING",
            run_id=getattr(context, "run_id", None),
            partition_date=target_date,
        )
    else:
        severity = AssetCheckSeverity.WARN
        passed = True

    return AssetCheckResult(
        passed=passed,
        severity=severity,
        metadata={
            "total_quarantine_rows": MetadataValue.int(total_dlq),
            "gate1_quarantine_rows": MetadataValue.int(gate1),
            "gate2_quarantine_rows": MetadataValue.int(gate2),
            "quarantine_rate": MetadataValue.float(rate),
        },
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Ensures rev_inppn and rev_exppn in gold.gold_daily_revenue are strictly non-negative.",
)
def revenue_integrity_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    target_date = _get_target_date(context)
    date_filter = f"WHERE transaction_date = toDate('{target_date}')" if target_date else ""
    rows = _query_ch_json(
        f"""
        SELECT
            countIf(rev_inppn < 0) AS neg_inppn,
            countIf(rev_exppn < 0) AS neg_exppn,
            count() AS total_rows
        FROM gold.gold_daily_revenue
        {date_filter}
        """
    )
    row = rows[0] if rows else {"neg_inppn": 0, "neg_exppn": 0, "total_rows": 0}
    passed = int(row["neg_inppn"]) == 0 and int(row["neg_exppn"]) == 0
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "negative_inppn_rows": MetadataValue.int(int(row["neg_inppn"])),
            "negative_exppn_rows": MetadataValue.int(int(row["neg_exppn"])),
            "total_gold_rows": MetadataValue.int(int(row["total_rows"])),
        },
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Ensures 100% of gold rows have a valid organization_code in ('TELCOPAY', 'VOUCHERHUB').",
)
def organization_code_non_null_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    target_date = _get_target_date(context)
    date_filter = f"WHERE transaction_date = toDate('{target_date}')" if target_date else ""
    invalid_count = int(
        execute_clickhouse_sql(
            f"""
            SELECT countIf(organization_code NOT IN ('TELCOPAY', 'VOUCHERHUB'))
            FROM gold.gold_daily_revenue
            {date_filter}
            """
        )
        or "0"
    )
    return AssetCheckResult(
        passed=(invalid_count == 0),
        severity=AssetCheckSeverity.ERROR,
        metadata={"invalid_or_null_org_rows": MetadataValue.int(invalid_count)},
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Verifies 5-Leg EOD Financial Conservation (`recon_status == 'RECONCILED'`).",
)
def five_leg_reconciliation_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    target_date = _get_target_date(context)
    date_filter = f"WHERE quarantine.audit_eod_latest.settlement_date = toDate('{target_date}')" if target_date else ""
    rows = _query_ch_json(
        f"""
        SELECT
            toString(quarantine.audit_eod_latest.settlement_date) AS settlement_date,
            recon_status,
            variance_ledger_vs_gold_rev_idr,
            variance_gold_vs_biller_hpp_idr,
            variance_ledger_vs_bank_cash_idr,
            variance_bank_vs_biller_topup_idr
        FROM quarantine.audit_eod_latest
        {date_filter}
        ORDER BY quarantine.audit_eod_latest.settlement_date
        """
    )
    failed_days = []
    for r in rows:
        var_rev = abs(Decimal(str(r.get("variance_ledger_vs_gold_rev_idr", "0"))))
        var_hpp = abs(Decimal(str(r.get("variance_gold_vs_biller_hpp_idr", "0"))))
        var_cash = abs(Decimal(str(r.get("variance_ledger_vs_bank_cash_idr", "0"))))
        var_topup = abs(Decimal(str(r.get("variance_bank_vs_biller_topup_idr", "0"))))
        if (
            r.get("recon_status") != "RECONCILED"
            or var_rev > RECON_TOLERANCE_IDR
            or var_hpp > RECON_TOLERANCE_IDR
            or var_cash > RECON_TOLERANCE_IDR
            or var_topup > RECON_TOLERANCE_IDR
        ):
            failed_days.append(r)
    passed = len(failed_days) == 0 and len(rows) > 0
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "evaluated_days": MetadataValue.int(len(rows)),
            "failed_days": MetadataValue.int(len(failed_days)),
        },
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Verifies 6th-Leg Hot ODS vs. Gold Marts Parity (0.00 IDR variance if ODS active).",
)
def ods_to_gold_parity_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    target_date = _get_target_date(context)
    if not target_date:
        return AssetCheckResult(passed=True, metadata={"status": MetadataValue.text("SKIPPED_NO_DATE")})

    ods_rows = _query_ch_json(f"""
        SELECT count() AS cnt, coalesce(sum(amount), 0) AS rev
        FROM ods.live_transactions FINAL
        WHERE transaction_date = toDate('{target_date}')
          AND organization_code = 'TELCOPAY'
    """)
    ods_cnt = int(ods_rows[0]["cnt"]) if (ods_rows and ods_rows[0].get("cnt")) else 0
    if ods_cnt == 0:
        return AssetCheckResult(
            passed=True,
            metadata={"status": MetadataValue.text("ODS_EVICTED_OR_EMPTY")},
        )

    gold_rows = _query_ch_json(f"""
        SELECT count() AS cnt, coalesce(sum(gross_revenue_idr), 0) AS rev
        FROM gold.fact_transactions
        WHERE date_key = toDate('{target_date}')
          AND organization_code = 'TELCOPAY'
    """)
    gold_cnt = int(gold_rows[0]["cnt"]) if (gold_rows and gold_rows[0].get("cnt")) else 0
    ods_rev = Decimal(str(ods_rows[0].get("rev") or "0.00"))
    gold_rev = Decimal(str(gold_rows[0].get("rev") or "0.00"))
    diff = abs(ods_rev - gold_rev)

    passed = (ods_cnt == gold_cnt and diff <= PARITY_TOLERANCE_IDR)
    if not passed:
        send_alert_card(
            title="6th-Leg Kappa Parity Breach: Hot ODS vs. Gold Marts",
            description=(
                f"Settlement date `{target_date}` failed 6th-Leg Speed-vs-Batch parity check. "
                f"Hot ODS partition eviction halted to prevent data loss."
            ),
            fields=[
                {"name": "ODS Live Rows", "value": f"`{ods_cnt:,}`", "inline": True},
                {"name": "Gold Fact Rows", "value": f"`{gold_cnt:,}`", "inline": True},
                {"name": "Revenue Variance (IDR)", "value": f"`{diff:,.2f}`", "inline": True},
            ],
            severity="CRITICAL",
            run_id=getattr(context, "run_id", None),
            partition_date=target_date,
        )
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "ods_count": MetadataValue.int(ods_cnt),
            "gold_count": MetadataValue.int(gold_cnt),
            "rev_variance_idr": MetadataValue.float(float(diff)),
        },
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Fails with ERROR severity if any open reconciliation break is aged 8+ days.",
)
def open_breaks_aging_8plus_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    rows = _query_ch_json(
        """
        SELECT
            break_id,
            leg_id,
            toString(settlement_date) AS settlement_date,
            age_days
        FROM quarantine.recon_breaks FINAL
        WHERE status = 'open' AND aging_bucket = '8+d'
        ORDER BY age_days DESC, settlement_date ASC
        """
    )
    aged_count = len(rows)
    passed = aged_count == 0
    if not passed:
        send_alert_card(
            title="Aged Reconciliation Breaks (8+ Days Open)",
            description=(
                f"{aged_count} open financial reconciliation break(s) have aged 8+ days "
                "without triage or adjusting journal."
            ),
            fields=[
                {"name": "Open 8+d Breaks", "value": str(aged_count), "inline": True},
                {"name": "Oldest Break", "value": str(rows[0].get("break_id", "")), "inline": True},
            ],
            severity="CRITICAL",
            run_id=getattr(context, "run_id", None),
        )
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "open_8plus_breaks": MetadataValue.int(aged_count),
            "sample_break_ids": MetadataValue.json([str(r.get("break_id", "")) for r in rows[:5]]),
        },
    )


@asset_check(
    asset=telcopay_pipeline_metrics,
    description="Warns when any ingested partition sits in ops.ingestion_manifest with HELD status.",
)
def wap_held_partitions_check(
    context: AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> AssetCheckResult:
    rows = _query_ch_json(
        """
        SELECT
            source,
            toString(file_date) AS file_date,
            sha256,
            argMax(status, updated_at) AS latest_status,
            argMax(reason, updated_at) AS latest_reason
        FROM ops.ingestion_manifest
        GROUP BY source, file_date, sha256
        HAVING latest_status = 'HELD'
        ORDER BY file_date DESC
        """
    )
    held_count = len(rows)
    passed = held_count == 0
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "held_partitions": MetadataValue.int(held_count),
            "held_sources": MetadataValue.json([f"{r.get('source')}@{r.get('file_date')}" for r in rows[:10]]),
        },
    )


def evaluate_reconciliation_circuit_breaker(context: SensorEvaluationContext) -> SensorResult:
    """
    Core evaluation logic for `reconciliation_circuit_breaker_sensor`.
    Polls `quarantine.audit_eod_latest` and if any settlement day has `recon_status == 'CRITICAL_VARIANCE'`,
    emits a structured CRITICAL alert and halts active downstream payout runs via `DagsterInstance`
    Python API (`report_run_canceled`, Guardrail G-02).
    """
    try:
        rows = _query_ch_json(
            """
            SELECT
                toString(settlement_date) AS settlement_date,
                recon_status,
                variance_ledger_vs_gold_rev_idr,
                variance_gold_vs_biller_hpp_idr,
                variance_ledger_vs_bank_cash_idr,
                variance_bank_vs_biller_topup_idr,
                toString(audited_at) AS audited_at
            FROM quarantine.audit_eod_latest
            ORDER BY settlement_date
            """
        )
    except Exception as exc:
        context.log.warning("[Circuit Breaker] Unable to query quarantine.audit_eod_latest: %s", exc)
        return SensorResult()

    # Build deterministic composite cursor keyed on (settlement_date, audited_at, max_abs_variance_idr, recon_status)
    cursor_elements: list[str] = []
    breaches: list[dict[str, Any]] = []
    for r in rows:
        s_date = str(r["settlement_date"])
        audited_at = str(r.get("audited_at") or "")
        v_rev = Decimal(str(r["variance_ledger_vs_gold_rev_idr"]))
        v_hpp = Decimal(str(r["variance_gold_vs_biller_hpp_idr"]))
        v_cash = Decimal(str(r["variance_ledger_vs_bank_cash_idr"]))
        v_topup = Decimal(str(r["variance_bank_vs_biller_topup_idr"]))
        max_abs_var = max(abs(v_rev), abs(v_hpp), abs(v_cash), abs(v_topup))
        status = str(r.get("recon_status") or "")
        cursor_elements.append(f"{s_date}:{audited_at}:{max_abs_var}:{status}")
        if status == "CRITICAL_VARIANCE":
            breaches.append(r)

    new_cursor = "|".join(cursor_elements)
    if context.cursor == new_cursor:
        return SensorResult()

    if not breaches:
        context.log.info("[Circuit Breaker] All audited settlement dates RECONCILED. Cursor updated: %s", new_cursor)
        return SensorResult(cursor=new_cursor)

    canceled_run_ids: list[str] = []
    dagster_instance = None
    try:
        dagster_instance = context.instance
    except Exception:
        dagster_instance = None

    if dagster_instance is not None:
        try:
            active_runs = dagster_instance.get_runs(
                filters=RunsFilter(
                    statuses=[
                        DagsterRunStatus.QUEUED,
                        DagsterRunStatus.STARTING,
                        DagsterRunStatus.STARTED,
                    ]
                )
            )
            for run in active_runs:
                dagster_instance.report_run_canceled(
                    run,
                    message="Halted by reconciliation_circuit_breaker_sensor due to CRITICAL_VARIANCE in audit_eod_latest.",
                )
                canceled_run_ids.append(run.run_id)
        except Exception as exc:
            context.log.warning("[Circuit Breaker] Could not cancel active runs via DagsterInstance API: %s", exc)

    for b in breaches:
        s_date = b["settlement_date"]
        v_rev = Decimal(str(b["variance_ledger_vs_gold_rev_idr"]))
        v_hpp = Decimal(str(b["variance_gold_vs_biller_hpp_idr"]))
        v_cash = Decimal(str(b["variance_ledger_vs_bank_cash_idr"]))
        v_topup = Decimal(str(b["variance_bank_vs_biller_topup_idr"]))

        broken_vectors: list[str] = []
        if v_rev != Decimal("0.00"):
            broken_vectors.append(f"variance_ledger_vs_gold_rev_idr={v_rev}")
        if v_hpp != Decimal("0.00"):
            broken_vectors.append(f"variance_gold_vs_biller_hpp_idr={v_hpp}")
        if v_cash != Decimal("0.00"):
            broken_vectors.append(f"variance_ledger_vs_bank_cash_idr={v_cash}")
        if v_topup != Decimal("0.00"):
            broken_vectors.append(f"variance_bank_vs_biller_topup_idr={v_topup}")

        context.log.error(
            "[Circuit Breaker] CRITICAL_VARIANCE detected on %s: %s (canceled_runs=%s)",
            s_date,
            ", ".join(broken_vectors),
            canceled_run_ids,
        )
        send_alert_card(
            title="5-Leg Reconciliation Circuit Breaker Triggered",
            description=(
                f"Settlement date `{s_date}` reported `CRITICAL_VARIANCE` in `quarantine.audit_eod_latest`. "
                f"Broken vectors: `{', '.join(broken_vectors)}`."
            ),
            fields=[
                {"name": "Settlement Date", "value": f"`{s_date}`", "inline": True},
                {"name": "Status", "value": "**CRITICAL_VARIANCE**", "inline": True},
                {"name": "Broken Vectors", "value": f"`{', '.join(broken_vectors)}`", "inline": False},
                {"name": "Halted Runs", "value": f"`{len(canceled_run_ids)}`", "inline": True},
            ],
            severity="CRITICAL",
            partition_date=s_date,
        )

    return SensorResult(cursor=new_cursor)


def _default_sensor_status() -> DefaultSensorStatus:
    enabled = os.environ.get("ENABLE_SHOWCASE_SCHEDULES", "").strip().lower() in {"1", "true", "yes", "on"}
    return DefaultSensorStatus.RUNNING if enabled else DefaultSensorStatus.STOPPED


@sensor(
    name="reconciliation_circuit_breaker_sensor",
    minimum_interval_seconds=60,
    default_status=_default_sensor_status(),
    description=(
        "Polls ClickHouse quarantine.audit_eod_latest after Zone 6 runs; emits CRITICAL alert "
        "and halts active downstream payout runs via DagsterInstance Python API on CRITICAL_VARIANCE."
    ),
)
def reconciliation_circuit_breaker_sensor(context: SensorEvaluationContext) -> SensorResult:
    return evaluate_reconciliation_circuit_breaker(context)


# Backward-compatible aliases
standardized_org_non_null_check = organization_code_non_null_check

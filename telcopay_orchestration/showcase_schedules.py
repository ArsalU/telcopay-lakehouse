"""
telcopay_orchestration/showcase_schedules.py
==============================================
Dagster jobs, cron schedules, and self-healing sensor definitions driving the
multi-day real-clock `Asia/Jakarta` (`UTC+7`) production showcase.

Schedules remain `STOPPED` by default in local/CI environments and automatically
boot in `RUNNING` state when `ENABLE_SHOWCASE_SCHEDULES=true` is set in production.
"""

import logging
import os
from typing import Any

from dagster import (
    DefaultScheduleStatus,
    DefaultSensorStatus,
    OpExecutionContext,
    RunRequest,
    ScheduleDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    in_process_executor,
    job,
    op,
    sensor,
)
from sqlalchemy import text

logger = logging.getLogger("telcopay.showcase_schedules")

SHOWCASE_TIMEZONE = os.environ.get("SHOWCASE_TIMEZONE", "Asia/Jakarta").strip() or "Asia/Jakarta"


def showcase_schedules_enabled() -> bool:
    """Return True when automated real-clock showcase schedules/sensors should auto-start."""
    return os.environ.get("ENABLE_SHOWCASE_SCHEDULES", "").strip().lower() in {"1", "true", "yes", "on"}


def default_showcase_schedule_status() -> DefaultScheduleStatus:
    return DefaultScheduleStatus.RUNNING if showcase_schedules_enabled() else DefaultScheduleStatus.STOPPED


def default_showcase_sensor_status() -> DefaultSensorStatus:
    return DefaultSensorStatus.RUNNING if showcase_schedules_enabled() else DefaultSensorStatus.STOPPED


@op(description="Hourly Speed Layer health pulse, dictionary reload safeguard, and periodic Discord heartbeat.")
def showcase_hourly_pulse_op(context: OpExecutionContext) -> dict[str, Any]:
    from scripts.seed_multi_source import execute_clickhouse_sql
    from scripts.showcase_engine import apply_scd2_cutover_if_due, load_showcase_config, now_local
    from telcopay_orchestration.notifications.discord import send_activity_card
    from telcopay_orchestration.ops.ods_promoter import check_active_parts_health

    cfg = load_showcase_config()
    local_dt = now_local(cfg.timezone_name)
    cutover_res = apply_scd2_cutover_if_due(config=cfg, sync_clickhouse=True, notify=True)

    valid_cnt = int(execute_clickhouse_sql("SELECT count() FROM ods.live_transactions FINAL") or "0")
    dlq_cnt = int(execute_clickhouse_sql("SELECT count() FROM ods.live_quarantine_dlq FINAL") or "0")
    parts = check_active_parts_health("ods")

    context.log.info(
        "[Hourly Pulse %s] ods.live=%d, ods.dlq=%d, parts=%d (%s), cutover=%s",
        local_dt.strftime("%Y-%m-%d %H:%M %Z"),
        valid_cnt,
        dlq_cnt,
        parts["total_active_parts"],
        parts["status"],
        cutover_res.get("transitioned"),
    )

    # Dispatch periodic Discord heartbeat every 6 hours (00:00, 06:00, 12:00, 18:00 WIB)
    if local_dt.hour % 6 == 0:
        send_activity_card(
            title="Real-Clock Speed Layer Pulse (6h Check-In)",
            description=(
                f"Hot ODS streaming active as of `{local_dt.strftime('%Y-%m-%d %H:%M %Z')}`. "
                f"Active parts health: `{parts['status']}`."
            ),
            fields=[
                {"name": "ODS Live Rows", "value": f"`{valid_cnt:,}`", "inline": True},
                {"name": "ODS DLQ Rows", "value": f"`{dlq_cnt:,}`", "inline": True},
                {"name": "ODS Active Parts", "value": f"`{parts['total_active_parts']}`", "inline": True},
            ],
            partition_date=local_dt.date().isoformat(),
        )

    return {
        "local_time": local_dt.isoformat(),
        "ods_live_rows": valid_cnt,
        "ods_dlq_rows": dlq_cnt,
        "active_parts": parts["total_active_parts"],
        "scd2_transitioned": cutover_res.get("transitioned", False),
    }


@op(description="Generates yesterday's (D-1) Source 3/4/5 EOD settlement CSV drops at 00:05 WIB.")
def showcase_midnight_drop_op(context: OpExecutionContext) -> dict[str, Any]:
    from scripts.showcase_engine import generate_eod_drops_for_date

    res = generate_eod_drops_for_date()
    context.log.info("Midnight EOD drop generation result: %s", res)
    return res


@op(description="Executes scheduled Day 2 12:00 WIB SCD2 V1->V2 master cutover when due.")
def showcase_scd2_cutover_op(context: OpExecutionContext) -> dict[str, Any]:
    from scripts.showcase_engine import apply_scd2_cutover_if_due

    res = apply_scd2_cutover_if_due(sync_clickhouse=True, notify=True)
    context.log.info("SCD2 cutover check result: %s", res)
    return res


@op(description="Inspects quarantine.audit_eod_latest and restates Carrier CSV if CRITICAL_VARIANCE is active.")
def showcase_fault_heal_op(context: OpExecutionContext) -> dict[str, Any]:
    from scripts.showcase_engine import recover_fault_partition_if_critical

    res = recover_fault_partition_if_critical(notify=True)
    context.log.info("Showcase fault recovery result: %s", res)
    return res


@op(description="Evicts yesterday's reconciled Hot ODS partition after Zone 6 verification.")
def showcase_ods_evict_op(context: OpExecutionContext) -> dict[str, Any]:
    from scripts.showcase_engine import evict_settled_ods_partition

    res = evict_settled_ods_partition()
    context.log.info("Hot ODS post-verification eviction result: %s", res)
    return res


@job(
    executor_def=in_process_executor,
    tags={"dagster_worker_slot": "e2_single"},
    description="Hourly Speed Layer health pulse & cutover safeguard.",
)
def showcase_hourly_pulse_job():
    showcase_hourly_pulse_op()


@job(
    executor_def=in_process_executor,
    tags={"dagster_worker_slot": "e2_single"},
    description="Drops EOD Carrier/Bank/VoucherHub CSVs at 00:05 WIB.",
)
def showcase_midnight_drop_job():
    showcase_midnight_drop_op()


@job(
    executor_def=in_process_executor,
    tags={"dagster_worker_slot": "e2_single"},
    description="Applies SCD2 V1->V2 cutover on Day 2 at 12:00 WIB.",
)
def showcase_scd2_cutover_job():
    showcase_scd2_cutover_op()


@job(
    executor_def=in_process_executor,
    tags={"dagster_worker_slot": "e2_single"},
    description="Drops restated Carrier CSV to self-heal fault-day variance.",
)
def showcase_fault_heal_job():
    showcase_fault_heal_op()


@job(
    executor_def=in_process_executor,
    tags={"dagster_worker_slot": "e2_single"},
    description="Evicts reconciled Hot ODS partition at 00:45 WIB.",
)
def showcase_ods_evict_job():
    showcase_ods_evict_op()


def build_showcase_schedules() -> list[ScheduleDefinition]:
    """Build cron schedules aligned to `SHOWCASE_TIMEZONE` (`Asia/Jakarta`)."""
    status = default_showcase_schedule_status()
    return [
        ScheduleDefinition(
            name="telcopay_hourly_ods_schedule",
            job=showcase_hourly_pulse_job,
            cron_schedule="0 * * * *",
            execution_timezone=SHOWCASE_TIMEZONE,
            default_status=status,
        ),
        ScheduleDefinition(
            name="showcase_midnight_drop_schedule",
            job=showcase_midnight_drop_job,
            cron_schedule="5 0 * * *",
            execution_timezone=SHOWCASE_TIMEZONE,
            default_status=status,
        ),
        ScheduleDefinition(
            name="showcase_scd2_cutover_schedule",
            job=showcase_scd2_cutover_job,
            cron_schedule="0 12 * * *",
            execution_timezone=SHOWCASE_TIMEZONE,
            default_status=status,
        ),
        ScheduleDefinition(
            name="showcase_fault_heal_schedule",
            job=showcase_fault_heal_job,
            cron_schedule="55 0 * * *",
            execution_timezone=SHOWCASE_TIMEZONE,
            default_status=status,
        ),
        ScheduleDefinition(
            name="showcase_ods_evict_schedule",
            job=showcase_ods_evict_job,
            cron_schedule="35 1 * * *",
            execution_timezone=SHOWCASE_TIMEZONE,
            default_status=status,
        ),
    ]


def build_showcase_jobs() -> list[Any]:
    return [
        showcase_hourly_pulse_job,
        showcase_midnight_drop_job,
        showcase_scd2_cutover_job,
        showcase_fault_heal_job,
        showcase_ods_evict_job,
    ]


def build_showcase_recovery_sensor(partitioned_job: Any) -> Any:
    """Create a sensor that triggers a recovery replay run when restatement is queued."""

    @sensor(
        name="showcase_recovery_rerun_sensor",
        job=partitioned_job,
        minimum_interval_seconds=60,
        default_status=default_showcase_sensor_status(),
        description="Triggers partitioned ELT replay after Carrier CSV restatement resolves a CRITICAL_VARIANCE.",
    )
    def showcase_recovery_rerun_sensor(context: SensorEvaluationContext) -> SensorResult | SkipReason:
        from ledger.client import LedgerClient
        from telcopay_orchestration.assets.ingestion import get_postgres_credentials

        try:
            client = LedgerClient(db_url=get_postgres_credentials())
            with client.engine.begin() as conn:
                tbl_exists = conn.execute(
                    text("SELECT to_regclass('public.showcase_metadata') IS NOT NULL")
                ).scalar()
                if not tbl_exists:
                    return SkipReason("showcase_metadata table not initialized yet.")
                pending = conn.execute(
                    text("SELECT pending_recovery_partition FROM public.showcase_metadata WHERE id = 1")
                ).scalar()
                if not pending or pending == context.cursor:
                    return SkipReason("No pending showcase restatement partition.")

                s_date, _, token = str(pending).partition(":")
                parts_def = getattr(partitioned_job, "partitions_def", None)
                if parts_def is not None and not parts_def.has_partition_key(s_date):
                    return SkipReason(
                        f"Partition {s_date} not yet open in Dagster DailyPartitionsDefinition; preserving queued recovery."
                    )

                conn.execute(
                    text(
                        "UPDATE public.showcase_metadata "
                        "SET pending_recovery_partition = NULL, updated_at = CURRENT_TIMESTAMP "
                        "WHERE id = 1"
                    )
                )
        except Exception as exc:
            return SkipReason(f"Database unavailable while polling recovery queue: {exc}")

        run_key = f"showcase-heal-{s_date}-{token or 'replay'}"
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=run_key,
                    partition_key=s_date,
                    tags={"showcase/recovery_replay": "true", "showcase/token": token or ""},
                )
            ],
            cursor=str(pending),
        )

    return showcase_recovery_rerun_sensor

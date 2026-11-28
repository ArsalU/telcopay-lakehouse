"""
telcopay_orchestration/sensors/alert_sensors.py
===============================================
Dagster Run Failure Sensor for TelcoPay Lakehouse.
"""

import logging
import os

from dagster import DefaultSensorStatus, RunFailureSensorContext, run_failure_sensor

from telcopay_orchestration.notifications.discord import send_alert_card

logger = logging.getLogger("telcopay.sensors.alerts")


def handle_pipeline_failure_alert(context: RunFailureSensorContext) -> None:
    run = context.dagster_run
    run_id = run.run_id
    tags = run.tags or {}
    partition_date = tags.get("execution_date") or tags.get("dagster/partition") or "N/A"

    failure_msg = "Unknown execution error"
    if context.failure_event and context.failure_event.message:
        failure_msg = context.failure_event.message
    elif context.failure_reason:
        failure_msg = str(context.failure_reason)

    truncated_msg = failure_msg[:800] + ("..." if len(failure_msg) > 800 else "")
    fields = [
        {"name": "Pipeline Job", "value": f"`{run.job_name}`", "inline": True},
        {"name": "Status", "value": "**FAILED**", "inline": True},
        {"name": "Error Details", "value": f"```\n{truncated_msg}\n```", "inline": False},
    ]

    context.log.error(
        "[Captain Hook] Pipeline failure detected for partition %s (Run ID: %s). Dispatching alert.",
        partition_date,
        run_id,
    )
    send_alert_card(
        title="Dagster Pipeline Execution Failure",
        description=f"Job `{run.job_name}` encountered a fatal error during partition execution.",
        fields=fields,
        severity="CRITICAL",
        run_id=run_id,
        partition_date=partition_date,
    )


def _default_failure_sensor_status() -> DefaultSensorStatus:
    enabled = os.environ.get("ENABLE_SHOWCASE_SCHEDULES", "").strip().lower() in {"1", "true", "yes", "on"}
    return DefaultSensorStatus.RUNNING if enabled else DefaultSensorStatus.STOPPED


@run_failure_sensor(
    default_status=_default_failure_sensor_status(),
    description="Listens for execution failures in the TelcoPay ELT pipeline and dispatches Discord alert cards.",
)
def pipeline_failure_alert_sensor(context: RunFailureSensorContext):
    handle_pipeline_failure_alert(context)

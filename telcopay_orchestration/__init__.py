"""
telcopay_orchestration/__init__.py
==================================
TelcoPay Lakehouse - Unified 6-Zone Dagster Definitions.

Organizes the entire lakehouse across 6 semantic lineage zones:
  - Zone 1 (`1_ingestion`):
      `ods_live_transactions`, `source_1_telcopay_oltp_cdc`, `source_1_ledger_postings_cdc`, `source_2_master_api_sync`,
      `source_3_coretelco_biller_sftp`, `source_4_bank_mutations_bnv_fcsb`,
      `source_5_voucherhub_csv`, `telcopay_bronze_lookups`
  - Zone 2 (`2_bronze_staging`):
      `stg_transactions`, `stg_voucherhub_transactions`, `stg_master_data`,
      `stg_biller_settlement`, `stg_bank_mutations`, `stg_ledger_postings`, `stg_lookups`, `pattern_rules`
  - Zone 3 (`3_silver_cleansing`):
      `int_transactions_enriched`
  - Zone 4 (`4_quarantine_dlq`):
      `input_failures`, `transformation_failures`, `observability_gate`
  - Zone 5 (`5_gold_marts`):
      `dim_product`, `dim_organization`, `dim_time`, `fact_transactions`,
      `gold_daily_revenue`, `gold_monthly_product_summary`
  - Zone 6 (`6_reconciliation_audit`):
      `audit_eod_reconciliation`, `audit_eod_latest`, `gold_reconciliation_summary`,
      `telcopay_pipeline_metrics`
"""

import os
from typing import Any

_LAZY_EXPORTS: dict[str, Any] = {}


def _build_definitions() -> dict[str, Any]:
    if _LAZY_EXPORTS:
        return _LAZY_EXPORTS

    from dagster import (
        AssetSelection,
        Definitions,
        build_schedule_from_partitioned_job,
        define_asset_job,
        in_process_executor,
    )
    from dagster_dbt import DbtCliResource

    try:
        from dagster_dlt import DagsterDltResource
    except ImportError:
        from dagster import ConfigurableResource

        class DagsterDltResource(ConfigurableResource):  # type: ignore[no-redef]
            pass

    from telcopay_orchestration.assets.dbt import telcopay_dbt_assets, telcopay_dbt_project
    from telcopay_orchestration.assets.ingestion import (
        ZONE_1_INGESTION_ASSETS,
        daily_partitions,
    )
    from telcopay_orchestration.assets.monitoring import (
        five_leg_reconciliation_check,
        ods_to_gold_parity_check,
        open_breaks_aging_8plus_check,
        organization_code_non_null_check,
        quarantine_rate_check,
        reconciliation_circuit_breaker_sensor,
        revenue_integrity_check,
        telcopay_pipeline_metrics,
        wap_held_partitions_check,
    )
    from telcopay_orchestration.ops.quarantine_replay import quarantine_replay_job
    from telcopay_orchestration.ops.wap_release import release_held_load_job
    from telcopay_orchestration.resources import ClickHouseResource
    from telcopay_orchestration.sensors import (
        pipeline_failure_alert_sensor,
        stream_landing_sensor,
    )
    from telcopay_orchestration.showcase_schedules import (
        build_showcase_jobs,
        build_showcase_recovery_sensor,
        build_showcase_schedules,
        default_showcase_schedule_status,
    )

    operational_assets = (
        AssetSelection.groups(
            "1_ingestion",
            "2_bronze_staging",
            "3_silver_cleansing",
            "4_quarantine_dlq",
            "5_gold_marts",
            "6_reconciliation_audit",
        )
    )

    partitioned_job = define_asset_job(
        name="telcopay_daily_partitioned_elt",
        selection=operational_assets,
        partitions_def=daily_partitions,
        executor_def=in_process_executor,
        tags={"dagster_worker_slot": "e2_single", "heavy_dbt": "true"},
        description="Daily production ELT across all 6 TelcoPay Lakehouse lineage zones.",
    )

    daily_job = define_asset_job(
        name="telcopay_daily_elt",
        selection=operational_assets,
        executor_def=in_process_executor,
        tags={"dagster_worker_slot": "e2_single", "heavy_dbt": "true"},
        description="Unpartitioned full-sync ELT across all 6 TelcoPay Lakehouse lineage zones.",
    )

    partitioned_schedule = build_schedule_from_partitioned_job(
        job=partitioned_job,
        name="telcopay_daily_schedule",
        hour_of_day=0,
        minute_of_hour=15,
        default_status=default_showcase_schedule_status(),
    )
    showcase_jobs = build_showcase_jobs()
    showcase_schedules = build_showcase_schedules()
    showcase_recovery_sensor = build_showcase_recovery_sensor(partitioned_job)

    dbt_resource = DbtCliResource(
        project_dir=telcopay_dbt_project,
        target=os.environ.get("DBT_TARGET", "clickhouse_local"),
    )
    dlt_resource = DagsterDltResource()
    clickhouse_resource = ClickHouseResource()

    defs = Definitions(
        assets=[
            *ZONE_1_INGESTION_ASSETS,
            telcopay_dbt_assets,
            telcopay_pipeline_metrics,
        ],
        asset_checks=[
            quarantine_rate_check,
            revenue_integrity_check,
            organization_code_non_null_check,
            five_leg_reconciliation_check,
            ods_to_gold_parity_check,
            open_breaks_aging_8plus_check,
            wap_held_partitions_check,
        ],
        jobs=[partitioned_job, daily_job, quarantine_replay_job, release_held_load_job, *showcase_jobs],
        schedules=[partitioned_schedule, *showcase_schedules],
        sensors=[
            stream_landing_sensor,
            pipeline_failure_alert_sensor,
            reconciliation_circuit_breaker_sensor,
            showcase_recovery_sensor,
        ],
        resources={
            "dbt": dbt_resource,
            "dlt": dlt_resource,
            "clickhouse": clickhouse_resource,
        },
    )

    _LAZY_EXPORTS.update(
        {
            "OPERATIONAL_ASSETS": operational_assets,
            "partitioned_job": partitioned_job,
            "daily_job": daily_job,
            "partitioned_schedule": partitioned_schedule,
            "dbt_resource": dbt_resource,
            "dlt_resource": dlt_resource,
            "clickhouse_resource": clickhouse_resource,
            "defs": defs,
        }
    )
    return _LAZY_EXPORTS


def __getattr__(name: str) -> Any:
    if name in {
        "OPERATIONAL_ASSETS",
        "partitioned_job",
        "daily_job",
        "partitioned_schedule",
        "dbt_resource",
        "dlt_resource",
        "clickhouse_resource",
        "defs",
    }:
        return _build_definitions()[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(
        [
            *globals().keys(),
            "OPERATIONAL_ASSETS",
            "partitioned_job",
            "daily_job",
            "partitioned_schedule",
            "dbt_resource",
            "dlt_resource",
            "clickhouse_resource",
            "defs",
        ]
    )

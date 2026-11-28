"""
telcopay_orchestration/assets/dbt.py
====================================
TelcoPay Lakehouse - 6-Zone Semantic Lineage `TelcoPayDbtTranslator` & `@dbt_assets`.

Maps every `dbt_telcopay` node to its exact semantic zone (`2_bronze_staging` through
`6_reconciliation_audit`) and wires upstream `AssetKey` dependencies from `1_ingestion`:
  - `source("raw", "transactions")`                -> `AssetKey(["source_1_telcopay_oltp_cdc"])`
  - `source("raw", "ledger_postings")`             -> `AssetKey(["source_1_ledger_postings_cdc"])`
  - `source("raw", "master_*")`                    -> `AssetKey(["source_2_master_api_sync"])`
  - `source("raw", "biller_settlement")`           -> `AssetKey(["source_3_coretelco_biller_sftp"])`
  - `source("raw", "bank_mutations")`              -> `AssetKey(["source_4_bank_mutations_bnv_fcsb"])`
  - `source("raw", "voucherhub_transactions")`     -> `AssetKey(["source_5_voucherhub_csv"])`
  - `source("raw", "catalog_products" | "partner_tiers")` -> `AssetKey(["telcopay_bronze_lookups"])`

Strictly enforces `--threads 1` per Guardrail G-01.
"""

import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, AssetKey, RetryPolicy
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

DBT_PROJECT_DIR = Path(os.environ.get("DAGSTER_APP_DIR", Path(__file__).resolve().parents[2])) / "dbt_telcopay"
DBT_TARGET = os.environ.get("DBT_TARGET", "clickhouse_local")

telcopay_dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    target=DBT_TARGET,
)

SOURCE_ASSET_KEY_MAP: dict[str, AssetKey] = {
    "transactions": AssetKey(["source_1_telcopay_oltp_cdc"]),
    "ledger_postings": AssetKey(["source_1_ledger_postings_cdc"]),
    "master_products": AssetKey(["source_2_master_api_sync"]),
    "master_partners": AssetKey(["source_2_master_api_sync"]),
    "master_partner_contracts": AssetKey(["source_2_master_api_sync"]),
    "biller_settlement": AssetKey(["source_3_coretelco_biller_sftp"]),
    "bank_mutations": AssetKey(["source_4_bank_mutations_bnv_fcsb"]),
    "voucherhub_transactions": AssetKey(["source_5_voucherhub_csv"]),
    "catalog_products": AssetKey(["telcopay_bronze_lookups"]),
    "partner_tiers": AssetKey(["telcopay_bronze_lookups"]),
}

MODEL_ZONE_GROUP_MAP: dict[str, str] = {
    # Zone 2: 2_bronze_staging
    "stg_transactions": "2_bronze_staging",
    "stg_voucherhub_transactions": "2_bronze_staging",
    "stg_master_data": "2_bronze_staging",
    "stg_biller_settlement": "2_bronze_staging",
    "stg_bank_mutations": "2_bronze_staging",
    "stg_ledger_postings": "2_bronze_staging",
    "stg_lookups": "2_bronze_staging",
    "pattern_rules": "2_bronze_staging",
    # Zone 3: 3_silver_cleansing
    "int_transactions_enriched": "3_silver_cleansing",
    # Zone 4: 4_quarantine_dlq
    "input_failures": "4_quarantine_dlq",
    "transformation_failures": "4_quarantine_dlq",
    "observability_gate": "4_quarantine_dlq",
    # Zone 5: 5_gold_marts
    "dim_product": "5_gold_marts",
    "dim_organization": "5_gold_marts",
    "dim_time": "5_gold_marts",
    "fact_transactions": "5_gold_marts",
    "gold_daily_revenue": "5_gold_marts",
    "gold_monthly_product_summary": "5_gold_marts",
    # Zone 6: 6_reconciliation_audit
    "audit_eod_reconciliation": "6_reconciliation_audit",
    "audit_eod_latest": "6_reconciliation_audit",
    "gold_reconciliation_summary": "6_reconciliation_audit",
    "recon_breaks": "6_reconciliation_audit",
    "ops_pipeline_health": "6_reconciliation_audit",
}


class TelcoPayDbtTranslator(DagsterDbtTranslator):
    """Custom Dagster-dbt translator implementing the 6-Zone TelcoPay Lakehouse lineage."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        resource_type = dbt_resource_props.get("resource_type")
        name = str(dbt_resource_props.get("name", ""))
        if resource_type == "source" and name in SOURCE_ASSET_KEY_MAP:
            return SOURCE_ASSET_KEY_MAP[name]
        return AssetKey([name])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        name = str(dbt_resource_props.get("name", ""))
        if name in MODEL_ZONE_GROUP_MAP:
            return MODEL_ZONE_GROUP_MAP[name]
        tags = dbt_resource_props.get("tags") or []
        for tag in tags:
            if tag in (
                "2_bronze_staging",
                "3_silver_cleansing",
                "4_quarantine_dlq",
                "5_gold_marts",
                "6_reconciliation_audit",
            ):
                return str(tag)
        return super().get_group_name(dbt_resource_props)


@dbt_assets(
    manifest=telcopay_dbt_project.manifest_path,
    project=telcopay_dbt_project,
    dagster_dbt_translator=TelcoPayDbtTranslator(),
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def telcopay_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """
    Executes the `dbt_telcopay` medallion & 5-Leg reconciliation DAG (`threads: 1` per G-01).
    """
    execution_date = (
        (
            context.run.tags.get("execution_date")
            or context.run.tags.get("dagster/partition")
            or (context.partition_key if context.has_partition_key else None)
        )
        if context.run
        else None
    )
    cli_args = ["build", "--threads", "1"]
    if execution_date:
        cli_args.extend(["--vars", json.dumps({"execution_date": execution_date})])

    yield from dbt.cli(cli_args, context=context).stream()

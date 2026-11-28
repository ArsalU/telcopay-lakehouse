# RFC 09: Dagster 6-Zone Orchestration, Custom dbt Translator & Circuit Breakers

> **Status**: Ratified & Implemented  
> **Implementation**: `telcopay_orchestration/`

---

## 1. Six Semantic Lineage Zones

`telcopay_orchestration` segments all 28 software-defined assets across 6 semantic lineage zones:

| Zone | Dagster `group_name` | Assets |
| :--- | :--- | :--- |
| **Zone 1** | `1_ingestion` | `source_1_telcopay_oltp_cdc`, `source_1_ledger_postings_cdc`, `source_2_master_api_sync`, `source_3_coretelco_biller_sftp`, `source_4_bank_mutations_bnv_fcsb`, `source_5_voucherhub_csv`, `telcopay_bronze_lookups` |
| **Zone 2** | `2_bronze_staging` | `stg_transactions`, `stg_voucherhub_transactions`, `stg_master_data`, `stg_biller_settlement`, `stg_bank_mutations`, `stg_ledger_postings`, `stg_lookups`, `pattern_rules` |
| **Zone 3** | `3_silver_cleansing` | `int_transactions_enriched` |
| **Zone 4** | `4_quarantine_dlq` | `input_failures`, `transformation_failures`, `observability_gate` |
| **Zone 5** | `5_gold_marts` | `dim_product`, `dim_organization`, `dim_time`, `fact_transactions`, `gold_daily_revenue`, `gold_monthly_product_summary` |
| **Zone 6** | `6_reconciliation_audit` | `audit_eod_reconciliation`, `audit_eod_latest`, `gold_reconciliation_summary`, `telcopay_pipeline_metrics` |

## 2. Automated Circuit Breaker (`reconciliation_circuit_breaker_sensor`)

After Zone 6 materializes `quarantine.audit_eod_latest`, `reconciliation_circuit_breaker_sensor` polls ClickHouse:
- If `recon_status == 'CRITICAL_VARIANCE'`, it identifies the exact broken variance vector (`V1`..`V4`), dispatches a structured `CRITICAL` Discord alert card, and cancels active downstream runs via `context.instance.report_run_canceled(run, message=...)` in strict compliance with Guardrail `G-02` (never mutating the Dagster PostgreSQL database via raw SQL).

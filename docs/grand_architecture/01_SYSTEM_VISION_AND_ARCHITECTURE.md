# RFC 01: System Vision & 5-Source Clearing House Architecture (`TelcoPay Lakehouse`)

> **Status**: Ratified & Implemented  
> **Scope**: End-to-End 5-Source Telecom & Financial Clearing Topology

---

## 1. Executive Summary

**TelcoPay Lakehouse (`telcopay-lakehouse`)** is an open-source, production-grade reference architecture for a national telecommunications and fintech clearing house. It unifies two commercial switching platforms (**`TelcoPay`** core B2B switch and **`VoucherHub`** secondary reseller server) with upstream telecom carriers (**`CoreTelco Carrier`**, **`CellWave Direct Carrier`**) and corporate settlement banks (**`Bank Nusantara Virtual (BNV)`**, **`First Commercial Settlement Bank (FCSB)`**).

## 2. Five-Source Multi-Modal Topology

| Source # | System Name | Protocol / Format | Target Bronze Tables |
| :--- | :--- | :--- | :--- |
| **Source 1** | **TelcoPay Core OLTP & Double-Entry Ledger** | PostgreSQL (`:5434`) + Ed25519 Audit DMZ | `raw.transactions`, `raw.ledger_postings` |
| **Source 2** | **Enterprise Master Data & SCD2 Service** | FastAPI REST (`:8001`) + MinIO Parquet | `raw.master_products`, `raw.master_partners`, `raw.master_partner_contracts`, `raw.master_biller_topup_confirmations`, `raw.catalog_products`, `raw.partner_tiers` |
| **Source 3** | **CoreTelco Carrier SFTP Settlement** | Semicolon-delimited SFTP CSV (`;`) | `raw.biller_settlement` |
| **Source 4** | **Corporate Bank Statements (`BNV` & `FCSB`)** | Indonesian CSV (`15.000.000,00`) & English MCM CSV | `raw.bank_mutations` |
| **Source 5** | **VoucherHub Secondary Reseller Server** | Comma-delimited Reseller CSV Drops | `raw.voucherhub_transactions` |

## 3. Six-Zone Medallion & Audit Lineage

1. **`1_ingestion`**: Multi-modal extraction into ClickHouse `raw.*` and MinIO `telcopay-data-lake-raw`.
2. **`2_bronze_staging`**: Deterministic deduplication (`argMax(..., s._loaded_at)`) and multi-format currency/date parsing.
3. **`3_silver_cleansing`**: Dual-organization consolidation (`TELCOPAY` + `VOUCHERHUB`), Point-in-Time Closed-Open `[effective_from, effective_to)` SCD2 pricing, `1970-01-01` Epoch Bootstrap Guard, and 6-Level Waterfall tier resolution.
4. **`4_quarantine_dlq`**: Two-stage Split-Horizon Dead Letter Queue (`input_failures`, `transformation_failures`) and dynamic Z-score anomaly gate (`observability_gate`).
5. **`5_gold_marts`**: Partitioned Star Schema (`dim_product`, `dim_organization`, `dim_time`, `fact_transactions`) and executive revenue summaries.
6. **`6_reconciliation_audit`**: 5-Leg End-of-Day Financial Conservation Engine (`audit_eod_reconciliation`, `audit_eod_latest`, `gold_reconciliation_summary`) guarded by `reconciliation_circuit_breaker_sensor`.

# TelcoPay Lakehouse: Grand Architecture RFC Index

> **18 Grand Architecture RFCs** defining the technical specifications, mathematical invariants, cryptographic protocols, data contracts, and operational playbooks for the **TelcoPay 5-Source Financial & Telecom Clearing Lakehouse**.

---

## Technical Specifications Index

| RFC # | Document Title | Architectural Domain | Key Technical Mechanisms |
| :--- | :--- | :--- | :--- |
| **01** | [**RFC 01: System Vision & Architecture**](01_SYSTEM_VISION_AND_ARCHITECTURE.md) | High-Level Architecture | 6-Zone Lakehouse, 5 Ingestion Sources, Core Principles |
| **02** | [**RFC 02: Double-Entry Financial Ledger Core**](02_LEDGER_CORE_SPECIFICATION.md) | Financial Accounting Core | 16-Account COA, Zero-Sum DB Triggers, Compound 4-Line Clearings |
| **03** | [**RFC 03: Cryptographic Audit DMZ**](03_CRYPTOGRAPHIC_AUDIT_DMZ.md) | Cryptographic Verification | RFC 8785 JCS Canonicalization, SHA-256 Hash Chain, Ed25519 Signatures |
| **04** | [**RFC 04: Enterprise Master Data & SCD2**](04_ENTERPRISE_MASTER_DATA_AND_SCD2.md) | Master Data & Temporal Joins | FastAPI Service (:8001), Closed-Open `[effective_from, effective_to)` Temporal Join, 1970-01-01 Epoch Bootstrap |
| **05** | [**RFC 05: Five-Source Ingestion Topology**](05_FIVE_SOURCE_INGESTION_TOPOLOGY.md) | Data Ingestion | PostgreSQL CDC, FastAPI Sync, SFTP CSV, Dual Bank Statements, Resellers |
| **06** | [**RFC 06: ClickHouse Medallion Engine Design**](06_CLICKHOUSE_MEDALLION_ENGINE_DESIGN.md) | OLAP Staging & Warehouse | Deterministic `argMax(..., _loaded_at)`, `ReplacingMergeTree`, Star Schema |
| **07** | [**RFC 07: Two-Stage Quarantine & Self-Healing**](07_TWO_STAGE_QUARANTINE_AND_SELF_HEALING.md) | Data Quality & Recovery | Gate 1 Higher-Order Lambdas, Gate 2 Unmapped Entity Isolation, Replay |
| **08** | [**RFC 08: Five-Leg Financial Reconciliation**](08_FIVE_LEG_FINANCIAL_RECONCILIATION.md) | Financial Conservation | 5-Leg Cross-System Invariants, 4 Variance Vectors, Circuit Breaker |
| **09** | [**RFC 09: Dagster 6-Zone Orchestration**](09_DAGSTER_6ZONE_ORCHESTRATION_AND_SENSORS.md) | Orchestration & Sensors | 22-Asset 6-Zone Asset Graph, Custom `TelcoPayDbtTranslator`, Sensors |
| **10** | [**RFC 10: Chaos Engineering & Anomaly Simulation**](10_CHAOS_ENGINEERING_AND_ANOMALY_SIMULATION.md) | Resilience & Testing | Missing Biller, Ghost Settlement, Price Mismatch, Unrecorded Topup |
| **11** | [**RFC 11: CI/CD 8-Gate Verification Pipeline**](11_CICD_8GATE_VERIFICATION_PIPELINE.md) | Automation & Continuous Delivery | 8-Gate Live Verification Matrix, UTF-8 Encoding & Lint Gate |
| **12** | [**RFC 12: Security & Credential Hygiene**](12_SECURITY_AND_CREDENTIAL_HYGIENE.md) | Security & Governance | Least-Privilege ClickHouse/PostgreSQL Roles, Zero Plaintext Secrets |
| **13** | [**RFC 13: Performance Engineering & Memory Guard**](13_PERFORMANCE_AND_OOM_PREVENTION.md) | Resource Management | Single-Thread Execution (`threads: 1`), Memory Guard XML Enforcement |
| **14** | [**RFC 14: Data Contracts & Schema Evolution**](14_DATA_CONTRACTS_AND_SCHEMA_EVOLUTION.md) | Data Governance | Producer/Consumer Schemas, Semantic Versioning, Schema Migration Tests |
| **15** | [**RFC 15: Multi-Tenant Clearing Routing**](15_MULTI_TENANT_CLEARING_ROUTING.md) | Multi-Tenancy | `TELCOPAY` vs. `VOUCHERHUB` Revenue Models, 6-Level Waterfall Resolution |
| **16** | [**RFC 16: Statistical Observability & Z-Score Gates**](16_OBSERVABILITY_AND_ZSCORE_GATES.md) | Data Observability | Volume Z-Score Outlier Detection, Discord Webhook Incident Alerts |
| **17** | [**RFC 17: Disaster Recovery & Backfill Playbook**](17_DISASTER_RECOVERY_AND_BACKFILL_PLAYBOOK.md) | Reliability Engineering | Point-in-Time Historical Partition Replay, Audit Chain Integrity |
| **18** | [**RFC 18: Day-2 Operational Runbook**](18_OPERATIONAL_RUNBOOK.md) | Operations & Support | `CRITICAL_VARIANCE` Incident Triage, Quarantine Heals, Support Runbook |

---

## Reading Order Recommendations

- **Start Here (Business Context & "Why" Behind Every Decision)**: Read [**Context & Architectural Decision-Making Guide (`../CONTEXT_AND_DECISION_MAKING.md`)**](../CONTEXT_AND_DECISION_MAKING.md) first to understand the clearing house business model, the two operational clocks (`TelcoPay` Intraday Hot ODS vs. `VoucherHub`/Biller/Bank EOD Settlement), and the trade-off matrix.
- **Executive & System Architects**: Start with [RFC 01](01_SYSTEM_VISION_AND_ARCHITECTURE.md), [RFC 05](05_FIVE_SOURCE_INGESTION_TOPOLOGY.md), and [RFC 08](08_FIVE_LEG_FINANCIAL_RECONCILIATION.md).
- **Financial & Settlement Engineers**: Read [RFC 02](02_LEDGER_CORE_SPECIFICATION.md), [RFC 03](03_CRYPTOGRAPHIC_AUDIT_DMZ.md), [RFC 04](04_ENTERPRISE_MASTER_DATA_AND_SCD2.md), and [RFC 15](15_MULTI_TENANT_CLEARING_ROUTING.md).
- **Data Platform & Analytics Engineers**: Read [RFC 06](06_CLICKHOUSE_MEDALLION_ENGINE_DESIGN.md), [RFC 07](07_TWO_STAGE_QUARANTINE_AND_SELF_HEALING.md), [RFC 09](09_DAGSTER_6ZONE_ORCHESTRATION_AND_SENSORS.md), and [RFC 13](13_PERFORMANCE_AND_OOM_PREVENTION.md).
- **DevOps & Site Reliability Engineers**: Read [RFC 10](10_CHAOS_ENGINEERING_AND_ANOMALY_SIMULATION.md), [RFC 11](11_CICD_8GATE_VERIFICATION_PIPELINE.md), [RFC 16](16_OBSERVABILITY_AND_ZSCORE_GATES.md), and [RFC 18](18_OPERATIONAL_RUNBOOK.md).

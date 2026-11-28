# TelcoPay Lakehouse: Documentation Hub

Welcome to the documentation hub for **TelcoPay Lakehouse**. Pick the reading path that matches what you want to see first.

## Pick Your Reading Path

| Audience / Goal | Start Here | What You Get in 2 Minutes |
| :--- | :--- | :--- |
| **Recruiters, PMs & Domain Context** | [`CONTEXT_AND_DECISION_MAKING.md`](CONTEXT_AND_DECISION_MAKING.md) | One Rp 50,000 transaction walkthrough, dual-clock problem, and 6 architectural trade-offs. |
| **System Architects & Data Engineers** | [`ARCHITECTURE.md`](ARCHITECTURE.md) | 6-Zone flow diagram, Hot ODS (`ods.*`), Zero-JVM Bronze snapshots, SCD2 joins, and Gold schema. |
| **Finance & Reconciliation Logic** | [`SETTLEMENT_ENGINE.md`](SETTLEMENT_ENGINE.md) | VAT (`INPPN` / `EXPPN`) math, 6-level tier waterfall, 5-leg + 6th-leg conservation, and replay. |
| **Cloud Benchmarks & Live Proof** | [`benchmarks/phase3.md`](benchmarks/phase3.md) | `7.1x` incremental speedup plus the live 3-day GCP `e2-medium` `2.49M`-transaction showcase. |

---

## Core Architecture & Engineering Specs

| Document | Focus |
| :--- | :--- |
| [**Context & Decision-Making (`CONTEXT_AND_DECISION_MAKING.md`)**](CONTEXT_AND_DECISION_MAKING.md) | Plain-English prepaid clearing domain guide, two-clock architecture, and trade-off matrix. |
| [**Architecture Deep Dive (`ARCHITECTURE.md`)**](ARCHITECTURE.md) | End-to-end 6-Zone topology, PostgreSQL ledger + Ed25519 audit chain, Hot ODS, and Medallion models. |
| [**Settlement Engine (`SETTLEMENT_ENGINE.md`)**](SETTLEMENT_ENGINE.md) | Historical VAT/PPN formulas, 6-level pricing waterfall, EOD conservation checks, and DLQ replay. |
| [**Time Model (`time_model.md`)**](time_model.md) | Strict separation of 5 temporal coordinates (`transaction_timestamp`, `effective_from`, `_ingested_at`, `_source_version`, `_loaded_at`) and lineage. |
| [**Data Quality Tiers (`dq_tiers.md`)**](dq_tiers.md) | Tier 1 boundary contracts, Tier 2 row-level quarantine, and Tier 3 Write-Audit-Publish (WAP) partition gates. |

---

## Verification, Benchmarks & Contributors

| Document | Focus |
| :--- | :--- |
| [**Scale Benchmark & Live Showcase (`benchmarks/phase3.md`)**](benchmarks/phase3.md) | `3,830 MiB` container budget, `50k rows/day` stress benchmark (`7.1x` speedup), and live 3-day GCP `2.49M`-tx cloud results (`0.00 IDR` variance). |
| [**Phase 4 Hardening Report (`benchmarks/phase4.md`)**](benchmarks/phase4.md) | Non-root Docker containers, SHA-256 dependency lockfiles, pinned SSH deployments, and declarative dbt 1.8 unit tests. |
| [**Single-Date Incremental Backfill Proof (`backfill_demo.md`)**](backfill_demo.md) | CityHash64 partition checksums proving `--vars` targeted backfills touch only the target date. |
| [**Fault Injection Matrix (`dirt_matrix.md`)**](dirt_matrix.md) | Auto-generated catalog of deterministic dirty-data patterns verified against Gate 1 / Gate 2 rules. |
| [**Stream & Simulator Toolkit (`../generator/README.md`)**](../generator/README.md) | Synthetic traffic generators, chaos injection, and simulated carrier/bank/reseller sources. |
| [**Contributing Guide (`CONTRIBUTING.md`)**](CONTRIBUTING.md) | Local Docker quickstart, dbt `1.8.9` setup, test commands, and `G-01` to `G-04` PR checklist. |

---

## Operations, Decisions & Design RFCs

- **Runbooks**: [`circuit_breaker_triage.md`](runbooks/circuit_breaker_triage.md) | [`quarantine_replay.md`](runbooks/quarantine_replay.md) | [`disaster_recovery.md`](runbooks/disaster_recovery.md) | [`key_rotation.md`](runbooks/key_rotation.md)
- **Architecture Decision Records**: [`ADR 0001: Bronze Object Storage + ClickHouse Serving`](adr/0001-iceberg-bronze-clickhouse-serving.md) | [`ADR 0002: Accounting Reversals vs. Deletes`](adr/0002-accounting-reversals-vs-physical-deletes.md)
- **RFC Directory (`01` to `18`)**: [`Grand Architecture RFC Index (`grand_architecture/README.md`)`](grand_architecture/README.md)

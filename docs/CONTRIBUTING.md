# Contributing to TelcoPay Lakehouse

Thank you for your interest in contributing to **TelcoPay Lakehouse (`telcopay-lakehouse`)**!

---

## Local Development Workflow

### 1. Prerequisites
- Docker & Docker Compose
- Python 3.10+ (recommended: Python 3.11 or 3.12)
- Pinned dbt stack from `requirements.runtime.in` / `requirements.txt`: `dbt-core==1.8.9` and `dbt-clickhouse==1.8.9`

### 2. Quickstart
```bash
# Clone repository
git clone https://github.com/ArsalU/telcopay-lakehouse.git
cd telcopay-lakehouse
cp .env.example .env

# Launch stack, migrate, seed 5 sources, build dbt_telcopay, and verify
make quickstart
```

### 3. Running Verification Suites
```bash
# Gate 0: UTF-8 & Encoding Verification
python scripts/verify_anonymization.py

# Gate 2: Cryptographic Audit Chain Verification
python scripts/verify_audit_chain.py

# Full Pytest Suite
pytest tests/ -v
```

---

## Before Opening a PR (Engineering Guardrails)

| Guardrail / Check | Requirement | Why It Matters |
| :--- | :--- | :--- |
| **G-01: Single-Thread dbt** | Keep `threads: 1` across `dbt_telcopay/profiles.yml`, Dagster jobs, and CLI runs. | Prevents concurrent ClickHouse hash-join memory spikes on 4 GB hosts. |
| **G-02: No Raw Dagster SQL** | Never run raw `UPDATE` or `DELETE` against Dagster's PostgreSQL DB (`DagsterInstance` API / `dagster_runner.py` only). | Protects run metadata consistency and daemon locks. |
| **G-03: Deterministic Dedup** | Never use `anyLast()`; use `argMax(..., tuple(record_revision, _loaded_at))` / `argMax(..., _loaded_at)` + `FINAL` on `ReplacingMergeTree`. | Guarantees repeatable query results across parallel ClickHouse blocks. |
| **G-04: Ledger & Encoding** | Preserve public signatures in `ledger/common/posting.py` and keep files UTF-8 clean (`python scripts/verify_anonymization.py`). | Prevents financial contract drift and Windows-1252 Mojibake. |
| **Tests** | Run `pytest tests/ -v` after edits. | Confirms zero regressions across ingestion, ledger, and reconciliation guards. |

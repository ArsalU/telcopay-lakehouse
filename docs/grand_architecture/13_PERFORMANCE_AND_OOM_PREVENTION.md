# RFC 13: Performance Engineering & ClickHouse OOM Prevention (`threads: 1`)

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/profiles.yml`, `deploy/clickhouse_config/memory_guard.xml`, `deploy/clickhouse_config/user_memory_guard.xml`

---

## 1. Guardrail G-01: Single-Thread Deterministic dbt Execution

ClickHouse parallelizes each individual SQL query across all available CPU cores internally. Running multiple concurrent dbt models (`threads > 1`) multiplies peak hash-table and temporal `LEFT JOIN` memory consumption simultaneously, triggering the Linux OOM killer on constrained VMs (`2 GiB` to `6 GiB` RAM).

Therefore:
1. `dbt_telcopay/profiles.yml` sets `threads: 1` across `clickhouse_local`, `clickhouse_docker`, `clickhouse_prod`, and `ci`.
2. `telcopay_orchestration/assets/dbt.py` explicitly passes `["build", "--threads", "1"]`.
3. `deploy/clickhouse_config/memory_guard.xml` caps server memory usage and enables external disk spill (`max_bytes_before_external_group_by`, `max_bytes_before_external_sort`).

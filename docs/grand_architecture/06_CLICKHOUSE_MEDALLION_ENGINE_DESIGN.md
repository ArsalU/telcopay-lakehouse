# RFC 06: ClickHouse Medallion Engine Design & Deterministic Deduplication

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/`, `deploy/clickhouse_config/memory_guard.xml`

---

## 1. ClickHouse Storage Engine Selection

| Layer | Schema | Materialization / Engine | Ordering & Partitioning |
| :--- | :--- | :--- | :--- |
| **Raw Landing** | `raw` | `ReplacingMergeTree(_loaded_at)` | Ordered by natural primary key (`tx_id`, `posting_id`, `settlement_id`, `mutation_id`) |
| **Bronze Staging** | `raw` (`stg_*`) | `MergeTree()` | Deduplicated via `argMax(col, s._loaded_at)` grouped by natural key |
| **Silver Cleansing** | `silver` | `MergeTree()` | `ORDER BY (transaction_date, organization_code, tx_id)` |
| **Quarantine & Audit** | `quarantine` | `MergeTree()` / `View` | `ORDER BY (settlement_date)` or `(quarantine_stage, tx_id)` |
| **Gold Star Schema** | `gold` | `MergeTree()` | `fact_transactions` partitioned by `toYYYYMM(date_key)` |

## 2. Why `anyLast()` Is Forbidden (Guardrail G-03)

ClickHouse executes `GROUP BY` across multiple parallel data parts and processor threads. Aggregation functions such as `any()` or `anyLast()` depend on physical block scan order and are non-deterministic. Every Bronze and Silver model in `dbt_telcopay` strictly uses:
```sql
argMax(s.column_name, s._loaded_at) AS column_name
```
Wait-free, 100% deterministic deduplication is guaranteed regardless of part merge timing.

## 3. ClickHouse Alias Resolution Rule

In ClickHouse SQL, if an output column alias (`AS _loaded_at` or `AS settlement_date`) matches an unqualified column name inside another aggregate or `WHERE` clause in the same `SELECT` block, ClickHouse substitutes the output alias. All `dbt_telcopay` models qualify input columns with table aliases (`max(s._loaded_at) AS _loaded_at`) to prevent `Code: 184 (ILLEGAL_AGGREGATION)`.

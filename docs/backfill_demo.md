# Single-Date Incremental Backfill Proof (`2026-06-02`)

This document proves that a single-date incremental `dbt build` targeting `--vars '{"start_date": "2026-06-02", "end_date": "2026-06-02"}'` re-materializes **only** the targeted date window (`2026-06-02`) while leaving adjacent dates (`2026-06-01` and `2026-06-03`) untouched, with deterministic row counts and business-column `groupBitXor(cityHash64(...))` checksums.

## What This Proves (In 15 Seconds)
- **Target partition rebuilt identically**: `2026-06-02` refreshed its `updated_at` / `audited_at` timestamps while producing the exact same `biz_hash` checksum and `160` revenue rows.
- **Neighbor partitions stayed cold**: `2026-06-01` and `2026-06-03` kept identical row counts, identical `biz_hash` values, and untouched timestamps.
- **Full suite passed cleanly**: All `102` models, tests, seeds, and unit tests completed in `9.23s` with `threads: 1`.

---

## 1. Environment & Backfill Command Executed

Baseline lakehouse data was seeded with `python scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE` followed by a clean initial `dbt build --full-refresh --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1` (`PASS=102 WARN=0 ERROR=0 SKIP=0 TOTAL=102` in `9.65s`).

Next, the single-date incremental backfill command was executed against ClickHouse (`localhost:8123`):

```powershell
$env:TELCOPAY_ENV = "local"
$env:CLICKHOUSE_USER = "default"
$env:CLICKHOUSE_PASSWORD = "clickhouse"
.\.venv\Scripts\dbt.exe build --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1 --vars "{start_date: '2026-06-02', end_date: '2026-06-02'}"
```

Observed dbt output:

```text
Finished running 6 table models, 12 incremental models, 1 seed, 77 data tests, 4 view models, 2 unit tests in 0 hours 0 minutes and 9.23 seconds (9.23s).
Completed successfully
Done. PASS=102 WARN=0 ERROR=0 SKIP=0 TOTAL=102
```

---

## 2. Per-Date Checksums & Timestamp Comparison (Before vs. After `2026-06-02` Backfill)

Checksums were computed in ClickHouse using:
- `count()`
- `groupBitXor(cityHash64(<business columns>))` (`biz_hash`)
- `max(_loaded_at)` / `max(updated_at)` / `max(audited_at)` (`max_ts`)

### `gold.gold_daily_revenue FINAL` (incremental `delete+insert`, `unique_key='transaction_date'`, `partition_by='toYYYYMM(transaction_date)'`)

| Date | Before Count | After Count | Before `biz_hash` | After `biz_hash` | Before `max(updated_at)` | After `max(updated_at)` | Outcome |
| :--- | ---: | ---: | ---: | ---: | :--- | :--- | :--- |
| `2026-06-01` | 157 | 157 | `2009612049785723855` | `2009612049785723855` | `2026-11-14 06:21:07` | `2026-11-14 06:21:07` | **Untouched** |
| `2026-06-02` | 160 | 160 | `10149359007687179263` | `10149359007687179263` | `2026-11-14 06:21:07` | `2026-11-14 06:25:05` | **Re-materialized (hash identical)** |
| `2026-06-03` | 160 | 160 | `10758763418918331372` | `10758763418918331372` | `2026-11-14 06:21:07` | `2026-11-14 06:21:07` | **Untouched** |

### `quarantine.audit_eod_reconciliation` (append-only 5-leg audit log, filtered via `incremental_where_clause('settlement_date')`)

| Date | Before Count | After Count | Before `biz_hash` | After `biz_hash` | Before `max(audited_at)` | After `max(audited_at)` | Outcome |
| :--- | ---: | ---: | ---: | ---: | :--- | :--- | :--- |
| `2026-06-01` | 1 | 1 | `12553214741385396479` | `12553214741385396479` | `2026-11-14 06:21:07.507099` | `2026-11-14 06:21:07.507099` | **Untouched** |
| `2026-06-02` | 1 | 2 | `6052536270843463696` | `0` (`h XOR h = 0`) | `2026-11-14 06:21:07.507099` | `2026-11-14 06:25:05.988447` | **New audit snapshot appended (identical leg totals)** |
| `2026-06-03` | 1 | 1 | `7459012248679054978` | `7459012248679054978` | `2026-11-14 06:21:07.507099` | `2026-11-14 06:21:07.507099` | **Untouched** |

### `quarantine.audit_eod_latest` (`argMax(..., audited_at) GROUP BY settlement_date` view)

| Date | Before Count | After Count | Before `biz_hash` | After `biz_hash` | Before `max(audited_at)` | After `max(audited_at)` | Outcome |
| :--- | ---: | ---: | ---: | ---: | :--- | :--- | :--- |
| `2026-06-01` | 1 | 1 | `7294975428063152823` | `7294975428063152823` | `2026-11-14 06:21:07.507099` | `2026-11-14 06:21:07.507099` | **Untouched** |
| `2026-06-02` | 1 | 1 | `6943591216505622346` | `6943591216505622346` | `2026-11-14 06:21:07.507099` | `2026-11-14 06:25:05.988447` | **Latest pointer advanced** |
| `2026-06-03` | 1 | 1 | `13030181083711843779` | `13030181083711843779` | `2026-11-14 06:21:07.507099` | `2026-11-14 06:21:07.507099` | **Untouched** |

### `gold.fact_transactions FINAL` & `silver.int_transactions_enriched FINAL`

Both transaction-grain models preserved exact row counts and business-column checksums across all three dates before and after the incremental run (`max(_loaded_at)` inherited from Bronze ingestion `2026-11-14 06:04:31`):

| Table | Date | Before / After Count | Before / After `biz_hash` |
| :--- | :--- | ---: | :--- |
| `silver.int_transactions_enriched FINAL` | `2026-06-01` | 500 / 500 | `11469954191373269698` / `11469954191373269698` |
| `silver.int_transactions_enriched FINAL` | `2026-06-02` | 500 / 500 | `14069631774575788381` / `14069631774575788381` |
| `silver.int_transactions_enriched FINAL` | `2026-06-03` | 500 / 500 | `1061425537234982306` / `1061425537234982306` |
| `gold.fact_transactions FINAL` | `2026-06-01` | 500 / 500 | `11167323217584202281` / `11167323217584202281` |
| `gold.fact_transactions FINAL` | `2026-06-02` | 500 / 500 | `5832181404396441401` / `5832181404396441401` |
| `gold.fact_transactions FINAL` | `2026-06-03` | 500 / 500 | `15134922644052017478` / `15134922644052017478` |

`quarantine.recon_breaks FINAL` remained empty (`0` rows) before and after the incremental build because the seeded baseline runs with `--anomaly-mode NONE`.

# RFC 07: Two-Stage Split-Horizon Quarantine & Synchronous Self-Healing Replay

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/quarantine/input_failures.sql`, `transformation_failures.sql`, `telcopay_orchestration/ops/quarantine_replay.py`

---

## 1. Split-Horizon Quarantine Architecture

Rather than dropping malformed or unmapped records silently, or failing an entire daily partition batch because of a single bad row, **TelcoPay Lakehouse** implements a Two-Stage Split-Horizon Dead Letter Queue:

### Gate 1: Structural & Schema Validation (`quarantine.input_failures`)
Evaluates every incoming row across both `stg_transactions` (`TELCOPAY`) and `stg_voucherhub_transactions` (`VOUCHERHUB`) using ClickHouse higher-order array lambda functions (`arrayFilter` and `arrayMap`):
- `NULL_OR_EMPTY_TX_ID` (`tx_id = ''`)
- `NON_POSITIVE_AMOUNT` (`amount <= 0`)
- `NON_POSITIVE_SELLING_PRICE` (`selling_price <= 0`)
- `NULL_OR_EMPTY_PRODUCT_CODE` (`product_code = ''`)
- `MISSING_TIMESTAMP` (`transaction_timestamp IS NULL`)

All violated rules for a row are collected into an `Array(String)` column (`error_reasons`) in a single vectorized pass.

### Gate 2: Referential & Enrichment Validation (`quarantine.transformation_failures`)
Evaluates enriched rows in `silver.int_transactions_enriched` that passed Gate 1 (`is_valid_input = 1`) but failed dimensional resolution:
- `UNMAPPED_PRODUCT_SKU` (`product_code = 'UNMAPPED_PRODUCT'`)
- `UNMAPPED_PARTNER_TIER` (`resolved_tier = 'UNMAPPED_PARTNER'`)

Only rows with `is_valid_input = 1 AND is_quarantined_gate2 = 0` are promoted into `gold.fact_transactions`.

## 2. Idempotent Self-Healing Replay (`mutations_sync = 1`)

When a missing SKU or partner contract is registered in Master Data, `replay_transformation_failures` (`telcopay_orchestration/ops/quarantine_replay.py`):
1. Reads the quarantined rows from `quarantine.transformation_failures`.
2. Applies healed attribute overrides and re-inserts the corrected records into `raw.transactions` (or `raw.voucherhub_transactions`) with a fresh `_loaded_at` timestamp.
3. Triggers `dbt run --threads 1` so `ReplacingMergeTree` / `argMax(..., s._loaded_at)` promotes the healed transaction into `gold.fact_transactions`.
4. Executes synchronous ClickHouse deletion:
   ```sql
   ALTER TABLE quarantine.transformation_failures
   DELETE WHERE tx_id IN (...)
   SETTINGS mutations_sync = 1
   ```
   Using `SETTINGS mutations_sync = 1` blocks until the background merge mutation completes on disk, guaranteeing zero zombie rows remain in the DLQ.

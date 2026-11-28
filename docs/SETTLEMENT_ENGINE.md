# TelcoPay Lakehouse: Settlement Engine, 6-Leg Reconciliation & Quarantine

> **Financial Rules Compiled Into dbt SQL**: Business pricing, tax (`PPN`), 6-level partner fallback, EOD conservation proofs, and self-healing quarantine replay.
>
> **Why This Doc Matters for Data Engineering**: Financial formulas live directly inside tested SQL macros and dbt models (`calc_settlement_revenue.sql`, `int_transactions_enriched.sql`, `audit_eod_reconciliation.sql`) so Finance and Engineering verify the exact same numbers down to `0.00 IDR`.

---

## 1. Dual Settlement Revenue Engine (`calc_settlement_revenue.sql`)

TelcoPay settles two commercial models across `TELCOPAY` and `VOUCHERHUB`:

1. **Principal Gross Margin Model (`INPPN`, tax-inclusive margin)**:
   $$\text{Gross Margin} = \text{Selling Price} - \text{Wholesale Cost (HPP)}$$
   $$\text{Net Revenue (Ex-PPN)} = \frac{\text{Gross Margin}}{1.0 + \text{PPN Rate}}$$
   - **Plain-English Example**: If a Rp 50,000 top-up costs TelcoPay Rp 47,225 wholesale (`Gross Margin = Rp 2,775`) under 11% VAT (`0.11`), net ex-tax revenue is `2,775 / 1.11 = Rp 2,500`. Supports Indonesian statutory tax history (`10%` pre-2022, `11%` 2022-2024, `12%` 2025+).

2. **Gateway / Switching Fee Model (`EXPPN`, switching fee)**:
   $$\text{Net Revenue} = \text{Partner Switching Fee}$$
   - **Plain-English Example**: For pure B2B switching partners (`EXPPN`), TelcoPay recognizes only the per-transaction switching fee rather than retail gross margin.

---

## 2. Six-Level Waterfall Tier Resolution (`int_transactions_enriched.sql`)

Every transaction evaluates pricing tiers in strict priority order so an exact historical contract always beats generic heuristics, while still exposing an explicit audit label (`tier_resolution_level`):

| Level | Audit Label | Matching Source | Rule Behavior |
| :---: | :--- | :--- | :--- |
| **L1** | `L1_SCD2_CONTRACT` | `stg_master_data` (`PARTNER_CONTRACT`) | Active point-in-time SCD2 contract (`effective_from <= tx_ts < effective_to`). |
| **L2** | `L2_PARTNER_LOOKUP` | `stg_lookups` (`PARTNER`) | Exact match on canonical `partner_code`. |
| **L3** | `L3_PATTERN_RULE` | `pattern_rules.csv` (`generate_pattern_rules`) | Deterministic substring match on `partner_name` (e.g., `SHOPAGORA`, `MINIMART`, `SWITCHNET`, `VOUCHERKIOSK`). |
| **L4** | `L4_ORG_DEFAULT` | `tx.organization_code` | Default tier `BUCKET_SERVER_TIER_1` when `organization_code = 'VOUCHERHUB'`. |
| **L5** | `L5_CARRIER_OVERRIDE` | `tx.product_name` | Direct carrier fallback `BUCKET_TELCO_DIRECT` when `product_name` contains `CELLWAVE`. |
| **L6** | `L6_UNMAPPED_PARTNER` | Fallback | Assigns `UNMAPPED_PARTNER` and isolates the row in Gate 2 Quarantine. |

---

## 3. Financial Conservation Engine (`audit_eod_reconciliation.sql` + `ods_to_gold_parity_check.sql`)

Every night must prove `0.00 IDR` unexplained variance across **5 independent batch legs** plus a **6th near-real-time (NRT) Speed-vs-Batch parity leg**:

| Leg Pair | Equation Verified | Expected Variance | What a Breach Means |
| :--- | :--- | :---: | :--- |
| **Leg 1 Ledger vs. Leg 2 Gold (Revenue)** | `Ledger Rev (4110 + 4115) - Gold Gross Revenue` | `0.00 IDR` | Missing CDC rows, dropped OLTP sales, or duplicate Silver/Gold writes. |
| **Leg 2 Gold vs. Leg 3 Biller SFTP (COGS/HPP)** | `Gold COGS HPP - CoreTelco Biller Deducted HPP` | `0.00 IDR` | Carrier billed a different wholesale price or dropped a transaction from SFTP. |
| **Leg 1 Ledger vs. Leg 4 Bank Cash (`BNV` + `FCSB`)** | `Ledger Net Cash (1111 + 1112) - Bank Net Cash` | `0.00 IDR` | Unmatched bank deposit wire or fee deduction missing from ledger accounts. |
| **Leg 4 Bank Debits vs. Leg 5 Topup Confirmations** | `Bank Replenish Debits - Master Confirmed Topups` | `0.00 IDR` | Inventory topup wire left the bank without matching carrier stock confirmation. |
| **Leg 6 Hot ODS vs. Gold Fact (Kappa Parity)** | `ODS Live Rows/Rev - Gold Settled Rows/Rev (TELCOPAY)` | `0 rows / 0.00 IDR` | Micro-batch streaming write dropped or skewed vs. Bronze; halts Hot ODS eviction. |

On any breach (`CRITICAL_VARIANCE` or 6th-Leg parity failure), `reconciliation_circuit_breaker_sensor` halts downstream reporting/eviction and fires a production alert.

<details>
<summary>Exact Conservation Formulas (Audit Reference)</summary>

1. $$\text{variance\_ledger\_vs\_gold\_rev\_idr} = \text{Leg 1 Revenue (4110 + 4115)} - \text{Leg 2 Gold Gross Revenue} = 0.00$$
2. $$\text{variance\_gold\_vs\_biller\_hpp\_idr} = \text{Leg 2 Gold COGS HPP} - \text{Leg 3 Biller Deducted HPP} = 0.00$$
3. $$\text{variance\_ledger\_vs\_bank\_cash\_idr} = \text{Leg 1 Net Cash (1111 + 1112)} - \text{Leg 4 Bank Net Cash} = 0.00$$
4. $$\text{variance\_bank\_vs\_biller\_topup\_idr} = \text{Leg 4 Biller Replenish DB} - \text{Leg 5 Confirmed Topups} = 0.00$$

</details>

---

## 4. Two-Stage Split-Horizon Quarantine & Self-Healing Replay

- **Gate 1 (`quarantine.input_failures`)**: Uses ClickHouse `arrayFilter` and `arrayMap` in a single pass to isolate structural failures (`NULL_OR_EMPTY_TX_ID`, `NON_POSITIVE_AMOUNT`, `NON_POSITIVE_SELLING_PRICE`, `NULL_OR_EMPTY_PRODUCT_CODE`, `MISSING_TIMESTAMP`).
- **Gate 2 (`quarantine.transformation_failures`)**: A dbt `view` over `int_transactions_enriched` exposing any record whose resolution landed on `UNMAPPED_PRODUCT` or `UNMAPPED_PARTNER`.
- **Self-Healing Replay (`telcopay_orchestration/ops/quarantine_replay.py`)**:
  1. Stages corrected master data or patched transaction rows back into `raw` and commits a new versioned Parquet snapshot (`post_heal_snapshot_id`).
  2. Rebuilds targeted models with `dbt run --threads 1`, causing repaired rows to exit the `quarantine.transformation_failures` view automatically and transition `OPEN -> HEALED` in `quarantine.dlq_replay_queue` (direct `ALTER TABLE ... DELETE` runs only in `run_dbt=False` unit test mode).

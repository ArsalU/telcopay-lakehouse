# Context & Architectural Decision-Making Guide

This guide explains the telecom payments domain behind **TelcoPay Lakehouse** in plain English so recruiters, product managers, finance leads, and engineers can follow every design choice before reading a line of SQL.

> **TL;DR (30-Second Read)**
> - **5 messy data feeds** (PostgreSQL live ledger, FastAPI pricing master, CoreTelco carrier SFTP CSV, BNV/FCSB dual corporate bank CSVs, and VoucherHub `T+1` reseller CSVs) must agree to `0.00 IDR` every night.
> - **Two different clocks**: live API sales stream in sub-minute views (`ods.*`), while daily batch settlement locks historical revenue cleanly on exact `[effective_from, effective_to)` price versions.
> - **Built for lean infrastructure**: runs the entire 6-container stack (`2.49M` transactions over a 3-day live GCP showcase) inside a single 4 GB RAM (`3,830 MiB` container budget) `e2-medium` VM with zero OOM kills.

---

## 1. Plain-English Walkthrough: One Rp 50,000 Transaction

TelcoPay acts as a wholesale clearing house for prepaid mobile credit (`pulsa`), data packages, game vouchers, and electricity tokens.

When a customer buys a **Rp 50,000** mobile top-up at a retail kiosk, five systems touch that sale:

1. **Sale (`TelcoPay Core OLTP`)**: Kiosk submits the order through TelcoPay's API. PostgreSQL records the sale (`harga_jual` / selling price) and a balanced double-entry journal (`OLTP`, Online Transaction Processing).
2. **Pricing Lookup (`Master Data Service`)**: TelcoPay checks the active wholesale cost (`hpp_biller`), Indonesian VAT (`PPN`), and partner rebate rate active at that exact second.
3. **Carrier Settlement (`CoreTelco SFTP`)**: The mobile carrier deducts wholesale cost from TelcoPay's prepaid float and drops a semicolon-delimited billing CSV at end of day.
4. **Bank Settlement (`BNV` & `FCSB`)**: Retail partners top up deposit wallets across two corporate bank accounts, producing daily statements in different languages and number formats (`BNV` in Indonesian, `FCSB` in English).
5. **Secondary Reseller Batch (`VoucherHub`)**: Smaller partner stores operate on an offline voucher server whose transaction CSV arrives in bulk the next morning (`T+1`).

If any one of these five records disagrees on timestamp, price, fee, or deposit amount, Finance needs an automated alert that night rather than a surprise during month-end close.

---

## 2. Core Challenges Solved by This Architecture

### A. Two Different Clocks (Near-Real-Time Stream vs. Next-Day Batch Files)
Core API transactions arrive 24/7 in milliseconds. Carrier billing files, corporate bank CSVs, and `VoucherHub` exports arrive hours later or the next morning.

Pure batch analytics leave operations blind during daytime spikes, while pure streaming without End-of-Day (`EOD`) conservation breaks whenever a bank deposit clears late. TelcoPay separates the two clocks cleanly:

- **Speed Layer (`ods.*`, Operational Data Store)**: Captures live Core API events in ClickHouse Materialized Views so ops teams track minute-by-minute volume and payload errors in `< 2s`.
- **Governed Medallion Warehouse (`Bronze -> Silver -> Gold`)**: Archives all five sources into versioned ZSTD Parquet snapshots on S3/GCS (via Zero-JVM PyIceberg) and ClickHouse `OLAP` tables to finalize daily profit and conservation proofs.

### B. Flash-Sale Traffic & Deposit Wallet Runway
During payday promotions, kiosks burn through prepaid deposit wallets far faster than nightly batch jobs run. Keeping `ods.live_transactions` updated continuously gives live visibility into burn rate while still leaving official financial close to EOD settlement.

### C. Mid-Month Price Edits, Shadow SKUs, and Carrier Failover
Wholesale carrier costs (`hpp_biller`) and partner rebate tiers (`custom_rebate_pct`) frequently change mid-month. Joining historical orders to *today's* `products` table silently rewrites yesterday's profit margins and breaks ledger reconciliation.

TelcoPay avoids retroactive drift using **SCD Type 2** (Slowly Changing Dimension Type 2, keeping dated `effective_from` / `effective_to` versions):

- `stg_master_data.sql` anchors every entity's first version (`version_num = 1`) to `1970-01-01 00:00:00` so early or slightly clock-skewed rows always find a match.
- `int_transactions_enriched.sql` executes a closed-open **`[effective_from, effective_to)` point-in-time `LEFT JOIN`** (`effective_from <= transaction_timestamp < effective_to`) to fetch the exact SKU cost and partner contract active at purchase time.

### D. Same-Day Rebates & 6-Level Commercial Waterfall
Partner margins rarely follow one flat rule. Silver enrichment evaluates a deterministic 6-level fallback waterfall (`L1_SCD2_CONTRACT` down to `L6_UNMAPPED_PARTNER`) so every transaction gets both a deterministic pricing tier and an explicit audit label (`tier_resolution_level`) explaining which rule matched.

### E. Protecting Healthy Data When External Files Break
Partner CSVs routinely arrive with broken encodings, negative amounts, or unmapped SKUs. Aborting the entire nightly batch for two bad rows delays reporting for a million valid transactions.

TelcoPay isolates defects in a **Split-Horizon Quarantine Dead Letter Queue (`DLQ`)**:

- **Gate 1 (`quarantine.input_failures`)**: Catches structural and parsing errors at staging without blocking healthy rows.
- **Gate 2 (`quarantine.transformation_failures`)**: Isolates unmapped SKUs/partners during Silver transformation while valid rows still publish to Gold.
- Once master data or mappings are repaired, quarantined rows replay cleanly via `quarantine_replay_job` without rebuilding unrelated dates.

### F. Tamper-Evident Financial Audit Trail
Plain log files do not hold up under financial audit. PostgreSQL enforces `SUM(DEBIT) == SUM(CREDIT)` via deferred database constraint triggers, blocks `UPDATE`/`DELETE` via immutability triggers, and chains every committed journal into `public.security_audit_events` (exposed via `audit_dmz.sealed_journal_chain`) using **RFC 8785 JCS**, **SHA-256** hashing, and **Ed25519** signatures.

---

## 3. Architectural Trade-Off Matrix (6 Key Decisions)

Every component was selected to stay fast and deterministic inside a single 4 GB GCP `e2-medium` host without JVM cluster overhead:

| Decision Area | Chosen Approach | Alternative Rejected | Practical Reason |
| :--- | :--- | :--- | :--- |
| **1. OLAP Warehouse & Concurrency** | ClickHouse + single-thread `dbt` (`threads: 1`) + `memory_guard.xml` | Distributed Spark / Trino clusters or multi-threaded dbt builds | ClickHouse parallelizes individual queries internally; `threads: 1` prevents concurrent hash-join OOMs on 4 GB RAM. |
| **2. Lakehouse Storage Format** | Zero-JVM PyIceberg + PostgreSQL SQL Catalog + ZSTD Parquet (`dlt_ingest`) | JVM-based Iceberg catalog (Hive Metastore / Nessie + Spark) | Saves gigabytes of idle JVM memory while retaining open Parquet snapshots, time-travel, and native ClickHouse C++ reads. |
| **3. Latency Architecture** | Dual Speed Layer (`ods.*` Hot ODS) + daily EOD medallion compaction | Pure overnight batch OR pure streaming without EOD close | Ops gets sub-minute live metrics immediately; finance gets deterministic 6-leg settlement once CSVs arrive. |
| **4. Temporal SCD2 Join** | Closed-open `[effective_from, effective_to)` `LEFT JOIN` + `1970-01-01` epoch bootstrap | Current-state `LEFT JOIN` (latest dimension snapshot only) | Preserves point-in-time historical margins across mid-month price cuts and prevents orphaned Version 1 lookups. |
| **5. Accounting Integrity** | PostgreSQL deferred double-entry triggers + `Ed25519` hash chain | Application-side balance checks + mutable logs | Database triggers enforce `debits == credits` on every SQL path, and cryptographic signatures detect tampering. |
| **6. Data Quality Strategy** | Two-Stage Quarantine DLQ (Gate 1 & Gate 2) + selective replay | Strict fail-fast batch aborts OR silent `COALESCE` masking bugs | Healthy orders settle on schedule while Finance sees every single broken row and its exact reason code. |

---

## 4. Glossary of Terms Used in This Repo

- **Closed-Open Temporal Join (`[effective_from, effective_to)`)**: A point-in-time join (`effective_from <= event_time < effective_to`) matching each sale to the exact dimension version active at transaction time.
- **DLQ (Dead Letter Queue)**: Dedicated quarantine tables/views storing rejected records alongside deterministic error codes for triage and replay.
- **EOD (End of Day)**: Daily financial cutover verifying all ingested sources balance to `0.00 IDR` unaccounted variance.
- **Ed25519 / JCS**: Cryptographic digital signature scheme paired with canonical JSON formatting (`RFC 8785`) so ledger seals verify deterministically.
- **HPP (`hpp_biller`)**: Wholesale carrier cost paid by TelcoPay per transaction.
- **ODS (Operational Data Store)**: Near-real-time (NRT) speed layer (`ods.*`) holding live intraday events before EOD archival and eviction.
- **OLTP / OLAP**: Operational transaction database (PostgreSQL) vs. analytical warehouse database (ClickHouse).
- **PPN (`INPPN` / `EXPPN`)**: Indonesian Value-Added Tax calculation modes (tax-inclusive margin extraction vs. tax-exclusive switching fee).
- **SCD Type 2**: Historical tracking pattern storing dated versions of changing master data (`effective_from`, `effective_to`, `is_current`, `version_num`).

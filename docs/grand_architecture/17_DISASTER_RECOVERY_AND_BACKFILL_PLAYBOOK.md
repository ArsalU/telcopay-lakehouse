# RFC 17: Disaster Recovery, Idempotent Backfill & Ledger Chain Verification Playbook

> **Status**: Ratified & Implemented  
> **Implementation**: `scripts/seed_multi_source.py`, `scripts/verify_audit_chain.py`, `scripts/dagster_runner.py`

---

## 1. Idempotent Partition Re-Materialization

Every ingestion and transformation stage in **TelcoPay Lakehouse** is idempotent:
1. **PostgreSQL Double-Entry Ledger**: Protected by `idempotency_key UNIQUE NOT NULL` on `public.journal_entries`. Re-running a settlement batch returns the existing `entry_id` without duplicating postings.
2. **ClickHouse Raw & Bronze Layers**: Protected by `ReplacingMergeTree(_loaded_at)` and `argMax(col, s._loaded_at)` in `stg_*` models.
3. **Full Historical Rebuild**:
   ```bash
   python scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE
   dbt seed --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
   dbt run  --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1 --full-refresh
   dbt test --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
   ```

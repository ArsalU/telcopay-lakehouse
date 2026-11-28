# RFC 11: CI/CD 8-Gate Live Verification Pipeline

> **Status**: Ratified & Implemented  
> **Implementation**: `.github/workflows/ci-pr.yml`

---

## 1. The Eight Verification Gates

Every pull request and push to `main` runs the 8-Gate Live Verification Pipeline in `.github/workflows/ci-pr.yml`:

1. **Gate 0: UTF-8 Encoding & Lint Gate**:
   - Executes `python scripts/verify_anonymization.py`, `ruff check`, and `sqlfluff lint --dialect clickhouse`.
2. **Gate 1: Infrastructure & Migration Bootstrap**:
   - Starts `postgres-oltp` (`:5434`), `postgres-ledger-test` (`:5436`), `minio` (`:9000`), and `clickhouse` (`:8123`), and applies migrations `001` to `006`.
3. **Gate 2: Double-Entry Ledger & Cryptographic DMZ Invariants**:
   - Runs `pytest tests/test_ledger_invariants.py tests/test_crypto_audit_dmz.py -v` and `python scripts/verify_audit_chain.py --test-db`.
4. **Gate 3: 5-Source Deterministic Seeding & Master API Health**:
   - Runs `python scripts/seed_multi_source.py --days 3 --rows-per-day 300 --anomaly-mode NONE` and `pytest tests/test_five_source_ingestion.py -v`.
5. **Gate 4: Full `dbt_telcopay` Build (`threads: 1`)**:
   - Runs `dbt seed --threads 1`, `dbt run --threads 1`, and `dbt test --threads 1`.
6. **Gate 5: Point-in-Time SCD2 (`[effective_from, effective_to)`) & `1970-01-01` Bootstrap**:
   - Runs `pytest tests/test_scd2_point_in_time.py -v`.
7. **Gate 6: 5-Leg Financial Conservation & Anomaly Detection**:
   - Runs `pytest tests/test_five_leg_reconciliation.py -v`.
8. **Gate 7: Quarantine Self-Healing Replay (`mutations_sync=1`) & 6-Zone Dagster Graph Load**:
   - Runs `pytest tests/test_quarantine_replay.py tests/test_dagster_lineage_and_segmentation.py -v`.

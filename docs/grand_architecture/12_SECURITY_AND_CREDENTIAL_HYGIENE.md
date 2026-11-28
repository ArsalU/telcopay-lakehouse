# RFC 12: Security, Least-Privilege DB Roles & Credential Hygiene

> **Status**: Ratified & Implemented  
> **Implementation**: `scripts/init_clickhouse_users.sql.template`, `deploy/clickhouse_config/`, `scripts/verify_anonymization.py`

---

## 1. Zero-Secret Git Hygiene

1. **No Tracked Credentials**:
   - `.env` and `dlt_ingest/.dlt/secrets.toml` are strictly gitignored; only `.env.example` and `dlt_ingest/.dlt/secrets.toml.example` are tracked.
   - `scripts/init_clickhouse_users.sql` is never committed; `scripts/init_clickhouse_users.sql.template` uses `IDENTIFIED WITH sha256_hash BY '${CLICKHOUSE_ETL_PASSWORD_SHA256_HEX}'`.
2. **PostgreSQL Cryptographic Audit DMZ Isolation**:
   - `audit_dmz.sealed_journal_chain` is protected by `BEFORE UPDATE OR DELETE OR TRUNCATE` triggers (`002` and `003` migrations) so even application database owners cannot mutate or truncate sealed audit records.
3. **Automated Gate 0 UTF-8 Encoding Verification**:
   - `scripts/verify_anonymization.py` enforces strict UTF-8 encoding and zero Windows-1252 Mojibake sequences across the entire repository.

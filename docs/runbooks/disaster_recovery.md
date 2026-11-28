# Disaster Recovery & Backup Runbook

> **Scope**: TelcoPay Lakehouse  
> **Recovery Time Objective (RTO)**: < 30 minutes  
> **Recovery Point Objective (RPO)**: < 24 hours (or intraday via Hot ODS)

---

## 1. Zero-Idle-Cost Storage Architecture
- **Persistent Data Disk**: GCP Persistent Disk `pd-standard` (25 GB mounted at `/mnt/data`), costing `$0.60/month` net of GCP's 30 GB Always-Free Tier.
- **Snapshot Policy**: Daily disk snapshots are opt-in via Terraform variable `enable_disk_snapshots = true`. When `false` (default), snapshot resting billing is `$0.00`.
- **System of Record**: Apache Iceberg tables in MinIO / GCS S3 bucket `telcopay-data-lake-raw`.

---

## 2. Taking an On-Demand Backup
Run the backup CLI locally or on the host VM:
```bash
python scripts/backup_lakehouse.py --mode all --dest-dir data/backups
```
This generates:
1. `clickhouse_metadata_<timestamp>.json`: DDL and row-count manifest for all medallion tables (`raw.*`, `silver.*`, `gold.*`, `quarantine.*`).
2. `postgres_logical_<timestamp>.sql`: PostgreSQL logical dump of double-entry ledger journals, accounts, and OLTP transactions.

---

## 3. Restoring After Node Disaster
If the GCP compute instance is lost:
1. **Re-provision Infrastructure**:
   ```bash
   cd terraform
   terraform init
   terraform apply
   ```
2. **Re-mount Persistent Volume or Restore from Snapshot**:
   If recovering from an automated disk snapshot:
   ```bash
   gcloud compute disks create telcopay-persistent-data-volume-restored \
       --source-snapshot=<SNAPSHOT_NAME> \
       --zone=us-central1-a
   ```
3. **Replay Iceberg System of Record**:
   ClickHouse tables are reconstructed by loading schemas via `scripts/seed_multi_source.py --skip-clickhouse` and executing:
   ```bash
   python -c "from dlt_ingest.iceberg_catalog import sync_iceberg_to_clickhouse_raw; sync_iceberg_to_clickhouse_raw('bronze', 'transactions', 'raw.transactions')"
   dbt build --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
   ```
4. **Verify Parity & Cryptographic Audit Chain**:
   ```bash
   python scripts/verify_audit_chain.py
   python scripts/guards/validate.py --phase 1
   ```

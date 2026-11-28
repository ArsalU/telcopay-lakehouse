# Runbook: Secrets & Cryptographic Key Rotation

> **Target Audience**: Security Engineers, Platform Ops, Cloud Architects  
> **System**: TelcoPay Lakehouse Security & Cryptographic DMZ Infrastructure  
> **Classification**: Security Standard Operating Procedure (SOP-003)

---

## 1. Scope & Key Inventory

The TelcoPay Lakehouse relies on four tiers of cryptographic secrets:
1. **Ed25519 Audit DMZ Signing Key**: Asymmetric keypair used to generate cryptographic seal hashes over double-entry accounting journals (`audit_dmz.sealed_journal_chain`).
2. **GCS S3-Interop HMAC Access & Secret Keys**: Used by ClickHouse `icebergS3()` and `s3()` table functions to access GCS buckets without exposing plaintext in queries.
3. **PostgreSQL OLTP & Dagster Metadata Credentials**: Passwords securing `telcopay_oltp` and Dagster state database.
4. **SSH Host & Deployment Keys**: Ed25519/RSA host keys for CI/CD remote VM dispatch.

---

## 2. Rotation Procedures

### 2.1 Ed25519 Audit DMZ Key Rotation
The cryptographic audit chain uses Canonical JSON (RFC 8785 / JCS) + SHA-256 hash chaining + Ed25519 digital signatures.

1. **Generate New Ed25519 Keypair**:
   ```python
   from cryptography.hazmat.primitives.asymmetric import ed25519
   from cryptography.hazmat.primitives import serialization

   private_key = ed25519.Ed25519PrivateKey.generate()
   public_key = private_key.public_key()

   priv_pem = private_key.private_bytes(
       encoding=serialization.Encoding.PEM,
       format=serialization.PrivateFormat.PKCS8,
       encryption_algorithm=serialization.NoEncryption(),
   )
   pub_pem = public_key.public_bytes(
       encoding=serialization.Encoding.PEM,
       format=serialization.PublicFormat.SubjectPublicKeyInfo,
   )
   print("Private Key:\n", priv_pem.decode())
   print("Public Key:\n", pub_pem.decode())
   ```
2. **Seal Previous Journal Chain**: Execute an audit barrier so all journal entries up to the rotation timestamp are sealed with the current key.
3. **Update Key Secret**: Update `LEDGER_AUDIT_PRIVATE_KEY` and `LEDGER_AUDIT_PUBLIC_KEY` in `/etc/telcopay/.env` and GitHub Secrets.
4. **Verify Cryptographic Chain Integrity**:
   ```bash
   python scripts/verify_audit_chain.py
   ```

---

### 2.2 GCS S3-Interop HMAC Key Rotation
ClickHouse authenticates to Google Cloud Storage via S3-interoperability HMAC keys wired through ClickHouse Named Collections (`lakehouse_s3`).

1. **Generate Secondary HMAC Key in GCP**:
   ```bash
   gcloud storage hmac create telcopay-lakehouse-engine@${PROJECT_ID}.iam.gserviceaccount.com
   ```
2. **Update Environment File**:
   Update `CLICKHOUSE_S3_ACCESS_KEY` and `CLICKHOUSE_S3_SECRET_KEY` in `/etc/telcopay/.env` and `docker-compose.yaml`.
3. **Reload ClickHouse Named Collections**:
   ```sql
   SYSTEM RELOAD CONFIG;
   ```
4. **Verify S3 / Iceberg Query Connectivity**:
   ```sql
   SELECT count() FROM icebergS3(lakehouse_s3, url = 'https://storage.googleapis.com/...');
   ```
5. **Deactivate & Delete Old HMAC Key**:
   ```bash
   gcloud storage hmac update <OLD_ACCESS_ID> --state=INACTIVE
   gcloud storage hmac delete <OLD_ACCESS_ID>
   ```

---

### 2.3 PostgreSQL OLTP Credentials Rotation
1. **Alter Password in PostgreSQL**:
   ```sql
   ALTER USER oltp_admin WITH PASSWORD '<NEW_STRONG_PASSWORD>';
   ```
2. **Update Application Services**: Update `POSTGRES_PASSWORD` in `/etc/telcopay/.env` and restart dependent containers (`telcopay_dagster_daemon_prod`, `telcopay_master_api_prod`).
3. **Verify Connection**:
   ```bash
   python -c "from sqlalchemy import create_engine; engine = create_engine('postgresql+psycopg2://oltp_admin:<NEW_STRONG_PASSWORD>@127.0.0.1:5434/telcopay_oltp'); engine.connect(); print('PostgreSQL Connection OK')"
   ```

---

### 2.4 SSH Host & Deployment Key Rotation
1. **Rotate VM Deployment Key**:
   Generate a new SSH keypair: `ssh-keygen -t ed25519 -C "telcopay-deploy-key" -f ~/.ssh/telcopay_deploy`.
2. **Add Public Key to Target VM**: Add the public key to `/home/telcopay_ops/.ssh/authorized_keys`.
3. **Update GitHub Secrets**: Replace `GCP_SSH_PRIVATE_KEY` and update `SSH_KNOWN_HOSTS` in GitHub Actions secrets.
4. **Verify Deployment Pipeline**: Trigger workflow dispatch with `StrictHostKeyChecking=yes`.

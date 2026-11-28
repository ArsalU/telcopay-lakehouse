# RFC 05: Five-Source Multi-Modal Ingestion Topology

> **Status**: Ratified & Implemented  
> **Implementation**: `generator/simulators/`, `scripts/seed_multi_source.py`, `telcopay_orchestration/assets/ingestion.py`

---

## 1. Ingestion Overview

Real-world financial clearing houses never ingest from a single homogeneous database. **TelcoPay Lakehouse** ingests across 5 heterogeneous operational interfaces:

1. **Source 1: Core OLTP & Double-Entry Ledger CDC (`source_1_telcopay_oltp_cdc`, `source_1_ledger_postings_cdc`)**:
   - Extracts `public.transactions` (`organization_code = 'TELCOPAY'`) and flattened journal postings (`public.postings` joined with `public.journal_entries` and `public.accounts`) into ClickHouse `raw.transactions` and `raw.ledger_postings`.
2. **Source 2: Enterprise Master Data FastAPI Service & MinIO Parquet Lookups (`source_2_master_api_sync`, `telcopay_bronze_lookups`)**:
   - Serves `/api/v1/products`, `/api/v1/partners`, `/api/v1/contracts`, and `/api/v1/lookup-export` on port `:8001`.
   - Exports Snappy-compressed `catalog_products.parquet` and `partner_tiers.parquet` to `s3://telcopay-data-lake-raw/raw_parquet/`, eliminating any dependency on manual `.xlsx` spreadsheets.
3. **Source 3: `CoreTelco Carrier` SFTP Semicolon CSV (`source_3_coretelco_biller_sftp`)**:
   - Drops daily semicolon-delimited (`;`) settlement files (`data/drops/biller/coretelco_settlement_YYYYMMDD.csv`) with headers `SETTLEMENT_ID;BILLER_CODE;PROVIDER_TX_ID;CLIENT_TX_ID;SKU_CODE;MSISDN;DENOM_IDR;DEDUCTED_HPP_IDR;BILLER_STATUS;SETTLEMENT_DATE;SETTLED_AT`.
4. **Source 4: Dual Corporate Bank Statements (`source_4_bank_mutations_bnv_fcsb`)**:
   - **`Bank Nusantara Virtual (BNV)`**: Indonesian corporate CSV (`Tanggal Transaksi,Keterangan,Cabang,Jumlah,Tipe,Saldo`) using period thousands separators and comma decimals (`15.000.000,00`).
   - **`First Commercial Settlement Bank (FCSB)`**: English Corporate MCM CSV (`Account_No,Value_Date,Reference_No,Description,Debit_Amount,Credit_Amount,Running_Balance`).
5. **Source 5: `VoucherHub` Secondary Reseller CSV Drops (`source_5_voucherhub_csv`)**:
   - Lands daily comma-delimited CSV batches (`data/drops/voucherhub/voucherhub_tx_YYYYMMDD.csv`) for `VoucherKiosk 01..13` with `organization_code = 'VOUCHERHUB'`.

# TelcoPay Lakehouse: Fault Injection & Data Quality Coverage Matrix

> **Generated From**: `tests/test_dirt_oracle.py` & `generator/corruptor/expected_outcomes.yaml`  
> **Total Registered Faults**: 27 across 7 Architectural Levels  
> **Verified Recall / False Positives**: 100.0% / 0  

---

| Fault ID | Level | Target Sources | Severity | Expected Outcome | Observed Reason Code | Handling Layer | Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `FILE_TRUNCATED` | FILE | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | High | `REJECT_FILE` | `CONTRACT_FILE_TRUNCATED_OR_TRAILER_MISMATCH` | Tier 1: Boundary Contract & Ingestion Manifest | **PASS** |
| `FILE_UTF8_BOM` | FILE | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Low | `AUTO_HEAL` | `N/A` | Tier 1: Boundary Contract Encoding Normalization | **PASS** |
| `FILE_MIXED_CRLF` | FILE | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Low | `AUTO_HEAL` | `N/A` | Tier 1: Boundary Contract Stream Reader | **PASS** |
| `FILE_REPEATED_HEADER` | FILE | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Medium | `QUARANTINE:CONTRACT_HEADER_REPEATED_MIDFILE` | `CONTRACT_HEADER_REPEATED_MIDFILE` | Tier 2: Boundary Contract Row Validator | **PASS** |
| `FILE_IDENTICAL_REDELIVERY` | FILE | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Low | `NO_EFFECT` | `N/A` | Tier 1: Ingestion Manifest Idempotency Gate | **PASS** |
| `FILE_RESTATEMENT_NEW_HASH` | FILE | source_3_biller_coretelco, source_5_voucherhub | Medium | `ALERT_ONLY` | `RESTATEMENT_SUPERSEDES_PRIOR_HASH` | Tier 1: Ingestion Manifest Restatement Handler | **PASS** |
| `SCHEMA_COLUMN_ADDED` | SCHEMA | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Low | `ALERT_ONLY` | `SCHEMA_DRIFT_ADDITIVE_COLUMN` | Tier 1: Ingestion Manifest Schema Drift Logger | **PASS** |
| `SCHEMA_COLUMN_RENAMED` | SCHEMA | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Critical | `REJECT_FILE` | `CONTRACT_REQUIRED_COLUMN_MISSING` | Tier 1: Boundary Contract Header Validator | **PASS** |
| `SCHEMA_COLUMNS_REORDERED` | SCHEMA | source_3_biller_coretelco, source_5_voucherhub | Medium | `REJECT_FILE` | `CONTRACT_COLUMN_ORDER_MISMATCH` | Tier 1: Boundary Contract Header Validator | **PASS** |
| `SCHEMA_TYPE_CHANGED` | SCHEMA | source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | High | `QUARANTINE:CONTRACT_AMOUNT_INVALID_TYPE` | `CONTRACT_AMOUNT_INVALID_TYPE` | Tier 2: Boundary Contract Field Type Validator | **PASS** |
| `FIELD_LOCALE_DECIMAL_SWAP` | FIELD | source_4_bank_bnv, source_4_bank_fcsb | High | `QUARANTINE:CONTRACT_AMOUNT_LOCALE_MISMATCH` | `CONTRACT_AMOUNT_LOCALE_MISMATCH` | Tier 2: Boundary Contract Locale Parser | **PASS** |
| `FIELD_THOUSANDS_SEP_INVALID` | FIELD | source_4_bank_bnv | Medium | `QUARANTINE:CONTRACT_AMOUNT_LOCALE_MISMATCH` | `CONTRACT_AMOUNT_LOCALE_MISMATCH` | Tier 2: Boundary Contract Locale Parser | **PASS** |
| `FIELD_DATE_FORMAT_SWAP` | FIELD | source_3_biller_coretelco, source_5_voucherhub | High | `QUARANTINE:CONTRACT_DATE_INVALID_FORMAT` | `CONTRACT_DATE_INVALID_FORMAT` | Tier 2: Boundary Contract Date Parser | **PASS** |
| `FIELD_SUBUNIT_CENTS_INFLATION` | FIELD | source_1_telcopay_oltp, source_3_biller_coretelco, source_5_voucherhub | Critical | `QUARANTINE:CONTRACT_AMOUNT_OUT_OF_RANGE` | `CONTRACT_AMOUNT_OUT_OF_RANGE` | Tier 2: Boundary Contract Range Validator | **PASS** |
| `FIELD_TIMEZONE_OFFSET_SHIFT` | FIELD | source_1_telcopay_oltp, source_5_voucherhub | Low | `AUTO_HEAL` | `N/A` | Tier 2: Boundary Contract Timestamp Normalizer | **PASS** |
| `FIELD_WHITESPACE_CASE_DRIFT` | FIELD | source_1_telcopay_oltp, source_3_biller_coretelco, source_5_voucherhub | Low | `AUTO_HEAL` | `N/A` | Tier 2: Boundary Contract Sanitizer | **PASS** |
| `ROW_INVALID_ENUM` | ROW | source_1_telcopay_oltp, source_3_biller_coretelco, source_5_voucherhub | High | `QUARANTINE:CONTRACT_STATUS_INVALID_ENUM` | `CONTRACT_STATUS_INVALID_ENUM` | Tier 2: Boundary Contract Enum Validator | **PASS** |
| `ROW_NEGATIVE_AMOUNT` | ROW | source_1_telcopay_oltp, source_5_voucherhub | Critical | `QUARANTINE:CONTRACT_AMOUNT_NON_POSITIVE` | `CONTRACT_AMOUNT_NON_POSITIVE` | Tier 2: Boundary Contract Value Validator | **PASS** |
| `ROW_NULL_REQUIRED_FIELD` | ROW | source_1_telcopay_oltp, source_3_biller_coretelco, source_4_bank_bnv, source_4_bank_fcsb, source_5_voucherhub | Critical | `QUARANTINE:CONTRACT_REQUIRED_FIELD_NULL` | `CONTRACT_REQUIRED_FIELD_NULL` | Tier 2: Boundary Contract Required Validator | **PASS** |
| `XREC_REVERSAL_BEFORE_ORIGINAL` | CROSS_RECORD | source_1_telcopay_oltp, source_1_ledger_postings | Medium | `AUTO_HEAL` | `N/A` | Zone 3: Silver Deterministic Revision Netting | **PASS** |
| `XREC_OUT_OF_ORDER_STATUS` | CROSS_RECORD | source_1_telcopay_oltp | Medium | `AUTO_HEAL` | `N/A` | Zone 3: Silver Deterministic Revision Netting | **PASS** |
| `XREC_ORPHAN_PRODUCT_REF` | CROSS_RECORD | source_1_telcopay_oltp, source_5_voucherhub | High | `QUARANTINE:UNMAPPED_PRODUCT_CODE` | `UNMAPPED_PRODUCT_CODE` | Zone 4: Dimensional Reference DLQ | **PASS** |
| `XREC_ORPHAN_PARTNER_REF` | CROSS_RECORD | source_1_telcopay_oltp, source_5_voucherhub | High | `QUARANTINE:UNMAPPED_PARTNER_ID` | `UNMAPPED_PARTNER_ID` | Zone 4: Dimensional Reference DLQ | **PASS** |
| `XSRC_AMOUNT_OFF_BY_ONE` | CROSS_SOURCE | source_3_biller_coretelco | High | `ALERT_ONLY` | `RECON_BREAK_AMOUNT_MISMATCH` | Zone 6: EOD Financial Reconciliation & Break Management | **PASS** |
| `XSRC_MISSING_IN_SETTLEMENT` | CROSS_SOURCE | source_3_biller_coretelco | Critical | `ALERT_ONLY` | `RECON_BREAK_MISSING_RIGHT` | Zone 6: EOD Financial Reconciliation & Break Management | **PASS** |
| `TEMP_LATE_MASTER_EPOCH_FALLBACK` | TEMPORAL | source_1_telcopay_oltp, source_5_voucherhub | Medium | `AUTO_HEAL` | `N/A` | Zone 3: Silver 1970-01-01 Epoch Bootstrap Version Fallback | **PASS** |
| `TEMP_BACKDATED_SCD2_VERSION` | TEMPORAL | source_1_telcopay_oltp, source_5_voucherhub | Medium | `AUTO_HEAL` | `N/A` | Zone 3: Silver Point-in-Time ASOF Interval Join | **PASS** |

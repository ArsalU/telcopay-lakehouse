"""
generator/corruptor/corruptor.py
================================
Deterministic Seeded Fault Corruptor & Truth Generator for TelcoPay Lakehouse.

Implements all 27 pre-registered fault classes across 7 architectural levels.
Strict Decoupling Invariant:
Zero imports or references to downstream orchestration, dbt models, quality gate names,
or dead-letter queue names.
"""

from __future__ import annotations

import copy
import json
import pathlib
import random
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from generator.corruptor.fault_catalog import FaultCatalog, load_fault_catalog


class FaultCorruptor:
    """
    Deterministic fault injection engine.
    Applies precise anomalies to in-memory records, CSV lines, and files.
    """

    def __init__(self, catalog: FaultCatalog | None = None, seed: int = 42) -> None:
        self.catalog = catalog or load_fault_catalog()
        self.seed = seed
        self.rng = random.Random(seed)

    def reseed(self, seed: int) -> None:
        self.seed = seed
        self.rng = random.Random(seed)

    # -------------------------------------------------------------------------
    # Level 1: File-Level Faults
    # -------------------------------------------------------------------------
    def apply_file_truncated(self, content_lines: list[str]) -> list[str]:
        """Truncates file prematurely, cutting off rows or trailer."""
        if len(content_lines) <= 2:
            return content_lines
        cutoff = max(1, len(content_lines) // 2)
        return content_lines[:cutoff]

    def apply_file_utf8_bom(self, raw_bytes: bytes) -> bytes:
        """Prepends UTF-8 BOM bytes 0xEF, 0xBB, 0xBF."""
        bom = b"\xef\xbb\xbf"
        return bom + raw_bytes if not raw_bytes.startswith(bom) else raw_bytes

    def apply_file_mixed_crlf(self, content_lines: list[str]) -> str:
        """Mixes Windows CRLF (\\r\\n) and Unix LF (\\n)."""
        out = []
        for i, line in enumerate(content_lines):
            clean = line.rstrip("\r\n")
            out.append(clean + ("\r\n" if i % 2 == 0 else "\n"))
        return "".join(out)

    def apply_file_repeated_header(self, content_lines: list[str]) -> list[str]:
        """Injects header row mid-stream."""
        if len(content_lines) <= 2:
            return content_lines
        header = content_lines[0]
        mid = len(content_lines) // 2
        return [*content_lines[:mid], header, *content_lines[mid:]]

    def apply_file_identical_redelivery(self, content: Any) -> Any:
        """Duplicate delivery; leaves content byte-identical."""
        return content

    def apply_file_restatement_new_hash(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Modifies a harmless non-key field, producing a new file hash for the same partition."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            target = new_rows[-1]
            if "customer_name" in target:
                target["customer_name"] = f"{target['customer_name']} (Restated)"
            elif "Description" in target:
                target["Description"] = f"{target['Description']} (Restated)"
            elif "reseller_name" in target:
                target["reseller_name"] = f"{target['reseller_name']} (Restated)"
        return new_rows

    # -------------------------------------------------------------------------
    # Level 2: Schema-Level Faults
    # -------------------------------------------------------------------------
    def apply_schema_column_added(self, csv_text: str, col_name: str = "new_campaign_code", default_val: str = "CAMP2026") -> str:
        """Appends an additive column to header and all rows."""
        lines = [line for line in csv_text.splitlines() if line.strip()]
        if not lines:
            return csv_text
        sep = ";" if ";" in lines[0] else ","
        new_lines = [lines[0] + sep + col_name]
        for line in lines[1:]:
            new_lines.append(line + sep + default_val)
        return "\n".join(new_lines) + "\n"

    def apply_schema_column_renamed(self, csv_text: str, old_col: str, new_col: str) -> str:
        """Renames a required column in the header."""
        lines = csv_text.splitlines()
        if not lines:
            return csv_text
        sep = ";" if ";" in lines[0] else ","
        headers = lines[0].split(sep)
        headers = [new_col if h.strip() == old_col else h for h in headers]
        lines[0] = sep.join(headers)
        return "\n".join(lines) + "\n"

    def apply_schema_columns_reordered(self, csv_text: str) -> str:
        """Swaps first two data columns in header and rows."""
        lines = csv_text.splitlines()
        if len(lines) < 2:
            return csv_text
        sep = ";" if ";" in lines[0] else ","
        new_lines = []
        for line in lines:
            parts = line.split(sep)
            if len(parts) >= 2:
                parts[0], parts[1] = parts[1], parts[0]
            new_lines.append(sep.join(parts))
        return "\n".join(new_lines) + "\n"

    def apply_schema_type_changed(self, rows: list[dict[str, Any]], field: str = "amount") -> list[dict[str, Any]]:
        """Injects non-numeric string literal into numeric field."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0][field] = "NOT_A_VALID_NUMBER"
        return new_rows

    # -------------------------------------------------------------------------
    # Level 3: Field-Level Faults
    # -------------------------------------------------------------------------
    def apply_field_locale_decimal_swap(self, raw_str: str, from_locale: str = "ID") -> str:
        """Swaps decimal separator between Indonesian (comma) and English (dot)."""
        if from_locale.upper() in ("ID", "BNV"):
            # Indonesian 15.000,00 -> English 15000.00
            return raw_str.replace(".", "").replace(",", ".")
        else:
            # English 15000.00 -> Indonesian 15.000,00
            return raw_str.replace(".", ",")

    def apply_field_thousands_sep_invalid(self, raw_str: str) -> str:
        """Inserts malformed thousands separator grouping."""
        return "15..000,,00"

    def apply_field_date_format_swap(self, date_iso: str) -> str:
        """Converts yyyy-MM-dd to dd/MM/yyyy."""
        parts = date_iso.split("-")
        if len(parts) == 3:
            return f"{parts[2]}/{parts[1]}/{parts[0]}"
        return date_iso

    def apply_field_subunit_cents_inflation(self, rows: list[dict[str, Any]], field: str = "amount") -> list[dict[str, Any]]:
        """Inflates monetary amount by 100x exceeding allowed ceiling."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            val = new_rows[0].get(field, 10000)
            try:
                new_rows[0][field] = float(val) * 1000000000.0
            except (ValueError, TypeError):
                new_rows[0][field] = 99999999999999.00
        return new_rows

    def apply_field_timezone_offset_shift(self, ts_str: str) -> str:
        """Adds explicit timezone offset (+07:00)."""
        return ts_str.replace(" ", "T") + "+07:00"

    def apply_field_whitespace_case_drift(self, val: str) -> str:
        """Pads with whitespace and alternates casing."""
        return f"  {val.lower()}  "

    # -------------------------------------------------------------------------
    # Level 4: Row-Level Semantic Faults
    # -------------------------------------------------------------------------
    def apply_row_invalid_enum(self, rows: list[dict[str, Any]], field: str = "status") -> list[dict[str, Any]]:
        """Sets status to an invalid uncontracted enum."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0][field] = "INVALID_UNCONTRACTED_STATUS"
        return new_rows

    def apply_row_negative_amount(self, rows: list[dict[str, Any]], field: str = "amount") -> list[dict[str, Any]]:
        """Sets amount to negative without being a formal reversal."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            val = new_rows[0].get(field, 10000)
            try:
                new_rows[0][field] = -abs(float(val))
            except (ValueError, TypeError):
                new_rows[0][field] = -5000.00
        return new_rows

    def apply_row_null_required_field(self, rows: list[dict[str, Any]], field: str = "msisdn") -> list[dict[str, Any]]:
        """Sets required join or audit field to None/empty."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0][field] = None
        return new_rows

    # -------------------------------------------------------------------------
    # Level 5: Cross-Record Faults
    # -------------------------------------------------------------------------
    def apply_xrec_reversal_before_original(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Generates out-of-order reversal with earlier timestamp than original."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            orig = new_rows[0]
            reversal = copy.deepcopy(orig)
            reversal["tx_id"] = f"{orig['tx_id']}-REV"
            reversal["status"] = "REVERSED"
            reversal["transaction_timestamp"] = "2026-06-01 00:00:01"
            new_rows.insert(0, reversal)
        return new_rows

    def apply_xrec_out_of_order_status(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Permutes revision/loaded timestamps."""
        new_rows = copy.deepcopy(rows)
        if len(new_rows) >= 2:
            new_rows[0], new_rows[1] = new_rows[1], new_rows[0]
        return new_rows

    def apply_xrec_orphan_product_ref(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Assigns product SKU that does not exist in master catalog."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0]["product_code"] = "SKU_UNREGISTERED_ORPHAN_999"
        return new_rows

    def apply_xrec_orphan_partner_ref(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Assigns partner ID that does not exist in master partner registry."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0]["partner_id"] = "PTR_UNREGISTERED_ORPHAN_999"
        return new_rows

    # -------------------------------------------------------------------------
    # Level 6: Cross-Source Faults
    # -------------------------------------------------------------------------
    def apply_xsrc_amount_off_by_one(self, biller_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Shifts wholesale deducted amount by 1 IDR in carrier settlement."""
        new_rows = copy.deepcopy(biller_rows)
        if new_rows:
            val = new_rows[0].get("wholesale_deducted_idr", 9500)
            try:
                new_rows[0]["wholesale_deducted_idr"] = float(val) + 1.0
            except (ValueError, TypeError):
                new_rows[0]["wholesale_deducted_idr"] = 9501.0
        return new_rows

    def apply_xsrc_missing_in_settlement(self, biller_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Drops one settlement row from carrier statement."""
        new_rows = copy.deepcopy(biller_rows)
        if new_rows:
            new_rows.pop(0)
        return new_rows

    # -------------------------------------------------------------------------
    # Level 7: Temporal & Point-in-Time Faults
    # -------------------------------------------------------------------------
    def apply_temp_late_master_epoch_fallback(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Sets event timestamp before earliest master version (triggers 1970-01-01 bootstrap)."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0]["transaction_timestamp"] = "2020-01-01 10:00:00"
            new_rows[0]["transaction_date"] = "2020-01-01"
        return new_rows

    def apply_temp_backdated_scd2_version(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Sets event timestamp into previous SCD2 validity window."""
        new_rows = copy.deepcopy(rows)
        if new_rows:
            new_rows[0]["transaction_timestamp"] = "2026-06-01 23:59:59"
            new_rows[0]["transaction_date"] = "2026-06-01"
        return new_rows


def generate_dirty_corpus_fixtures(target_dir: str | pathlib.Path, seed: int = 42) -> dict[str, pathlib.Path]:
    """
    Generates deterministic fixture files in tests/fixtures/dirty_corpus/ for all 27 fault classes
    plus clean ground-truth Parquet (truth/2026-06-01.parquet).
    """
    out_dir = pathlib.Path(target_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    truth_dir = out_dir / "truth"
    truth_dir.mkdir(parents=True, exist_ok=True)

    corruptor = FaultCorruptor(seed=seed)
    created: dict[str, pathlib.Path] = {}

    vh_header = "tx_id,transaction_timestamp,settlement_date,organization_code,reseller_id,reseller_name,msisdn,product_code,product_name,product_category,biller_code,denom_idr,wholesale_cost_hpp,selling_price_idr,reseller_fee_idr,status,source_sheet_status,voucher_serial"
    vh_r1 = "VH-CORP-001,2026-06-01 10:00:00,2026-06-01,VOUCHERHUB,VHR001,Kiosk Alpha,628123456789,TP-DATA-10GB,TelcoPay Data 10GB,DATA,TELCO,100000.00,95000.00,102000.00,2000.00,SUCCESS,SUCCESS,VSN001"
    vh_r2 = "VH-CORP-002,2026-06-01 11:00:00,2026-06-01,VOUCHERHUB,VHR001,Kiosk Alpha,628123456789,CW-PULSA-25K,CellWave Pulsa 25k,PULSA,TELCO,25000.00,24000.00,26000.00,1000.00,SUCCESS,SUCCESS,VSN002"
    sample_voucherhub = f"{vh_header}\n{vh_r1}\n{vh_r2}\n"

    sample_biller = (
        "settlement_id;settlement_date;tx_id;biller_serial_number;msisdn;sku_code;biller_status;wholesale_deducted_idr;biller_timestamp\n"
        "STL-001;2026-06-01;TX-001;BSN-101;628123456789;TP-DATA-10GB;SUCCESS;95000.00;2026-06-01 10:00:00\n"
        "STL-002;2026-06-01;TX-002;BSN-102;628123456789;CW-PULSA-25K;SUCCESS;24000.00;2026-06-01 11:00:00\n"
    )

    sample_bnv = (
        "Tanggal Transaksi,Keterangan,Cabang,Jumlah,Tipe,Saldo\n"
        '2026-06-01,TOPUP MITRA VHR001 REF BNV001,0141-KCU-NUSANTARA,"15.000.000,00",CR,"100.000.000,00"\n'
    )

    # 0. Clean ground truth Parquet + CSVs
    truth_rows = [
        {
            "tx_id": "VH-CORP-001",
            "transaction_timestamp": "2026-06-01 10:00:00",
            "settlement_date": "2026-06-01",
            "organization_code": "VOUCHERHUB",
            "reseller_id": "VHR001",
            "reseller_name": "Kiosk Alpha",
            "msisdn": "628123456789",
            "product_code": "TP-DATA-10GB",
            "denom_idr": Decimal("100000.00"),
            "wholesale_cost_hpp": Decimal("95000.00"),
            "selling_price_idr": Decimal("102000.00"),
            "gross_revenue_idr": Decimal("102000.00"),
            "reseller_fee_idr": Decimal("2000.00"),
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
        },
        {
            "tx_id": "VH-CORP-002",
            "transaction_timestamp": "2026-06-01 11:00:00",
            "settlement_date": "2026-06-01",
            "organization_code": "VOUCHERHUB",
            "reseller_id": "VHR001",
            "reseller_name": "Kiosk Alpha",
            "msisdn": "628123456789",
            "product_code": "CW-PULSA-25K",
            "denom_idr": Decimal("25000.00"),
            "wholesale_cost_hpp": Decimal("24000.00"),
            "selling_price_idr": Decimal("26000.00"),
            "gross_revenue_idr": Decimal("26000.00"),
            "reseller_fee_idr": Decimal("1000.00"),
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
        },
    ]
    truth_schema = pa.schema([
        ("tx_id", pa.string()),
        ("transaction_timestamp", pa.string()),
        ("settlement_date", pa.string()),
        ("organization_code", pa.string()),
        ("reseller_id", pa.string()),
        ("reseller_name", pa.string()),
        ("msisdn", pa.string()),
        ("product_code", pa.string()),
        ("denom_idr", pa.decimal128(18, 2)),
        ("wholesale_cost_hpp", pa.decimal128(18, 2)),
        ("selling_price_idr", pa.decimal128(18, 2)),
        ("gross_revenue_idr", pa.decimal128(18, 2)),
        ("reseller_fee_idr", pa.decimal128(18, 2)),
        ("status", pa.string()),
        ("source_sheet_status", pa.string()),
    ])
    truth_parquet = truth_dir / "2026-06-01.parquet"
    pq.write_table(pa.Table.from_pylist(truth_rows, schema=truth_schema), truth_parquet)
    (truth_dir / "2026-06-01_voucherhub.csv").write_text(sample_voucherhub, encoding="utf-8", newline="\n")
    (truth_dir / "2026-06-01_biller.csv").write_text(sample_biller, encoding="utf-8", newline="\n")
    created["TRUTH_PARQUET"] = truth_parquet

    # 1. FILE_TRUNCATED (full biller header + truncated mid-row body line)
    f_path = out_dir / "FILE_TRUNCATED.csv"
    f_path.write_text(
        "settlement_id;settlement_date;tx_id;biller_serial_number;msisdn;sku_code;biller_status;wholesale_deducted_idr;biller_timestamp\n"
        "STL-001;2026-06-01;TX-001\n",
        encoding="utf-8",
    )
    created["FILE_TRUNCATED"] = f_path

    # 2. FILE_UTF8_BOM
    f_path = out_dir / "FILE_UTF8_BOM.csv"
    f_path.write_bytes(corruptor.apply_file_utf8_bom(sample_voucherhub.encode("utf-8")))
    created["FILE_UTF8_BOM"] = f_path

    # 3. FILE_MIXED_CRLF
    f_path = out_dir / "FILE_MIXED_CRLF.csv"
    f_path.write_text(corruptor.apply_file_mixed_crlf(sample_voucherhub.splitlines()), encoding="utf-8")
    created["FILE_MIXED_CRLF"] = f_path

    # 4. FILE_REPEATED_HEADER
    f_path = out_dir / "FILE_REPEATED_HEADER.csv"
    lines = sample_voucherhub.splitlines(keepends=True)
    f_path.write_text("".join(corruptor.apply_file_repeated_header(lines)), encoding="utf-8")
    created["FILE_REPEATED_HEADER"] = f_path

    # 5. FILE_IDENTICAL_REDELIVERY
    f_path = out_dir / "FILE_IDENTICAL_REDELIVERY.csv"
    f_path.write_text(sample_voucherhub, encoding="utf-8")
    created["FILE_IDENTICAL_REDELIVERY"] = f_path

    # 6. FILE_RESTATEMENT_NEW_HASH
    f_path = out_dir / "FILE_RESTATEMENT_NEW_HASH.csv"
    f_path.write_text(sample_voucherhub.replace("Kiosk Alpha", "Kiosk Alpha (Restated)"), encoding="utf-8")
    created["FILE_RESTATEMENT_NEW_HASH"] = f_path

    # 7. SCHEMA_COLUMN_ADDED
    f_path = out_dir / "SCHEMA_COLUMN_ADDED.csv"
    f_path.write_text(corruptor.apply_schema_column_added(sample_voucherhub), encoding="utf-8")
    created["SCHEMA_COLUMN_ADDED"] = f_path

    # 8. SCHEMA_COLUMN_RENAMED
    f_path = out_dir / "SCHEMA_COLUMN_RENAMED.csv"
    f_path.write_text(corruptor.apply_schema_column_renamed(sample_voucherhub, "tx_id", "bad_tx_id"), encoding="utf-8")
    created["SCHEMA_COLUMN_RENAMED"] = f_path

    # 9. SCHEMA_COLUMNS_REORDERED
    f_path = out_dir / "SCHEMA_COLUMNS_REORDERED.csv"
    f_path.write_text(corruptor.apply_schema_columns_reordered(sample_biller), encoding="utf-8")
    created["SCHEMA_COLUMNS_REORDERED"] = f_path

    # 10. SCHEMA_TYPE_CHANGED
    f_path = out_dir / "SCHEMA_TYPE_CHANGED.csv"
    f_path.write_text(sample_voucherhub.replace(",100000.00,", ",NOT_A_VALID_NUMBER,"), encoding="utf-8")
    created["SCHEMA_TYPE_CHANGED"] = f_path

    # 11. FIELD_LOCALE_DECIMAL_SWAP
    f_path = out_dir / "FIELD_LOCALE_DECIMAL_SWAP.csv"
    f_path.write_text(
        "Account_No,Value_Date,Reference_No,Description,Debit_Amount,Credit_Amount,Running_Balance\n"
        'FCSB-1029384756,2026-06-01,REF-001,DEPOSIT,0.00,"15.000,00","100.000,00"\n',
        encoding="utf-8",
    )
    created["FIELD_LOCALE_DECIMAL_SWAP"] = f_path

    # 12. FIELD_THOUSANDS_SEP_INVALID
    f_path = out_dir / "FIELD_THOUSANDS_SEP_INVALID.csv"
    f_path.write_text(sample_bnv.replace("15.000.000,00", corruptor.apply_field_thousands_sep_invalid("15.000.000,00")), encoding="utf-8")
    created["FIELD_THOUSANDS_SEP_INVALID"] = f_path

    # 13. FIELD_DATE_FORMAT_SWAP
    f_path = out_dir / "FIELD_DATE_FORMAT_SWAP.csv"
    f_path.write_text(sample_voucherhub.replace(",2026-06-01,", f",{corruptor.apply_field_date_format_swap('2026-06-01')},", 1), encoding="utf-8")
    created["FIELD_DATE_FORMAT_SWAP"] = f_path

    # 14. FIELD_SUBUNIT_CENTS_INFLATION
    f_path = out_dir / "FIELD_SUBUNIT_CENTS_INFLATION.csv"
    f_path.write_text(sample_voucherhub.replace(",100000.00,", ",10000000000.00,", 1), encoding="utf-8")
    created["FIELD_SUBUNIT_CENTS_INFLATION"] = f_path

    # 15. FIELD_TIMEZONE_OFFSET_SHIFT
    f_path = out_dir / "FIELD_TIMEZONE_OFFSET_SHIFT.csv"
    shifted_ts = corruptor.apply_field_timezone_offset_shift("2026-06-01 17:00:00")
    f_path.write_text(sample_voucherhub.replace("2026-06-01 10:00:00", shifted_ts, 1), encoding="utf-8")
    created["FIELD_TIMEZONE_OFFSET_SHIFT"] = f_path

    # 16. FIELD_WHITESPACE_CASE_DRIFT
    f_path = out_dir / "FIELD_WHITESPACE_CASE_DRIFT.csv"
    f_path.write_text(
        sample_voucherhub.replace("VH-CORP-001", "  vh-corp-001  ")
        .replace(",VOUCHERHUB,", ",  voucherhub  ,", 1)
        .replace(",SUCCESS,SUCCESS,", ",  success  ,success,", 1),
        encoding="utf-8",
    )
    created["FIELD_WHITESPACE_CASE_DRIFT"] = f_path

    # 17. ROW_INVALID_ENUM
    f_path = out_dir / "ROW_INVALID_ENUM.csv"
    f_path.write_text(sample_voucherhub.replace("SUCCESS,SUCCESS,VSN001", "INVALID_ENUM,SUCCESS,VSN001"), encoding="utf-8")
    created["ROW_INVALID_ENUM"] = f_path

    # 18. ROW_NEGATIVE_AMOUNT
    f_path = out_dir / "ROW_NEGATIVE_AMOUNT.csv"
    f_path.write_text(sample_voucherhub.replace(",100000.00,", ",-100000.00,"), encoding="utf-8")
    created["ROW_NEGATIVE_AMOUNT"] = f_path

    # 19. ROW_NULL_REQUIRED_FIELD
    f_path = out_dir / "ROW_NULL_REQUIRED_FIELD.csv"
    f_path.write_text(sample_voucherhub.replace(",628123456789,", ",,", 1), encoding="utf-8")
    created["ROW_NULL_REQUIRED_FIELD"] = f_path

    # 20-27: Cross-record, Cross-source, and Temporal JSON fixtures
    base_rec = {
        "tx_id": "TX-CORP-001",
        "transaction_timestamp": "2026-06-01 10:00:00",
        "transaction_date": "2026-06-01",
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_CORP_01",
        "product_code": "TP-DATA-10GB",
        "amount": 100000.00,
        "customer_price": 102000.00,
        "wholesale_cost_hpp": 95000.00,
        "status": "SUCCESS",
        "record_revision": 0,
        "_loaded_at": "2026-06-01 10:00:00",
    }
    base_rec_2 = {**base_rec, "tx_id": "TX-CORP-002", "transaction_timestamp": "2026-06-01 11:00:00", "product_code": "CW-PULSA-25K", "amount": 25000.00, "customer_price": 26000.00, "wholesale_cost_hpp": 24000.00}

    # 20. XREC_REVERSAL_BEFORE_ORIGINAL
    rev_rows = corruptor.apply_xrec_reversal_before_original([base_rec])
    rev_rows[0]["amount"] = -100000.00
    rev_rows[0]["customer_price"] = -102000.00
    rev_rows[0]["wholesale_cost_hpp"] = -95000.00
    f_path = out_dir / "XREC_REVERSAL_BEFORE_ORIGINAL.json"
    f_path.write_text(json.dumps(rev_rows, indent=2), encoding="utf-8")
    created["XREC_REVERSAL_BEFORE_ORIGINAL"] = f_path

    # 21. XREC_OUT_OF_ORDER_STATUS
    rev_early = {**base_rec, "status": "SUCCESS", "record_revision": 2, "_loaded_at": "2026-06-01 10:00:00"}
    rev_late = {**base_rec, "status": "PENDING", "record_revision": 1, "_loaded_at": "2026-06-01 10:05:00"}
    f_path = out_dir / "XREC_OUT_OF_ORDER_STATUS.json"
    f_path.write_text(json.dumps([rev_early, rev_late], indent=2), encoding="utf-8")
    created["XREC_OUT_OF_ORDER_STATUS"] = f_path

    # 22. XREC_ORPHAN_PRODUCT_REF
    f_path = out_dir / "XREC_ORPHAN_PRODUCT_REF.json"
    f_path.write_text(json.dumps(corruptor.apply_xrec_orphan_product_ref([base_rec]), indent=2), encoding="utf-8")
    created["XREC_ORPHAN_PRODUCT_REF"] = f_path

    # 23. XREC_ORPHAN_PARTNER_REF
    f_path = out_dir / "XREC_ORPHAN_PARTNER_REF.json"
    f_path.write_text(json.dumps(corruptor.apply_xrec_orphan_partner_ref([base_rec]), indent=2), encoding="utf-8")
    created["XREC_ORPHAN_PARTNER_REF"] = f_path

    # 24. XSRC_AMOUNT_OFF_BY_ONE
    biller_clean = [
        {"settlement_id": "STL-001", "tx_id": "TX-CORP-001", "settlement_date": "2026-06-01", "wholesale_deducted_idr": 95000.00},
        {"settlement_id": "STL-002", "tx_id": "TX-CORP-002", "settlement_date": "2026-06-01", "wholesale_deducted_idr": 24000.00},
    ]
    f_path = out_dir / "XSRC_AMOUNT_OFF_BY_ONE.json"
    f_path.write_text(
        json.dumps({"internal": [base_rec, base_rec_2], "biller": corruptor.apply_xsrc_amount_off_by_one(biller_clean)}, indent=2),
        encoding="utf-8",
    )
    created["XSRC_AMOUNT_OFF_BY_ONE"] = f_path

    # 25. XSRC_MISSING_IN_SETTLEMENT
    f_path = out_dir / "XSRC_MISSING_IN_SETTLEMENT.json"
    f_path.write_text(
        json.dumps({"internal": [base_rec, base_rec_2], "biller": corruptor.apply_xsrc_missing_in_settlement(biller_clean)}, indent=2),
        encoding="utf-8",
    )
    created["XSRC_MISSING_IN_SETTLEMENT"] = f_path

    # 26. TEMP_LATE_MASTER_EPOCH_FALLBACK
    f_path = out_dir / "TEMP_LATE_MASTER_EPOCH_FALLBACK.json"
    f_path.write_text(json.dumps(corruptor.apply_temp_late_master_epoch_fallback([base_rec]), indent=2), encoding="utf-8")
    created["TEMP_LATE_MASTER_EPOCH_FALLBACK"] = f_path

    # 27. TEMP_BACKDATED_SCD2_VERSION
    f_path = out_dir / "TEMP_BACKDATED_SCD2_VERSION.json"
    f_path.write_text(json.dumps(corruptor.apply_temp_backdated_scd2_version([base_rec]), indent=2), encoding="utf-8")
    created["TEMP_BACKDATED_SCD2_VERSION"] = f_path

    return created

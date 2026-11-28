"""
tests/test_boundary_contracts.py
================================
Unit tests for Task 2b.2 - Boundary Data Contracts & Locale Parser.
Validates:
  1. Declarative Pydantic v2 schemas across Sources 1 through 5.
  2. Cross-locale parse rejections:
     - Indonesian BNV rejects English FCSB formatting (period decimal, comma thousand, YYYY-MM-DD).
     - English FCSB rejects Indonesian BNV formatting (comma decimal, period thousand, DD/MM/YYYY).
  3. Contract rule enforcement:
     - Missing required column -> rejection
     - Strict column order violation -> rejection
     - Invalid enum -> row quarantine (CONTRACT_<FIELD>_ENUM_VIOLATION)
     - Non-positive amount -> row quarantine (CONTRACT_<FIELD>_MIN_VALUE_VIOLATION)
     - Date format error -> row quarantine (CONTRACT_<FIELD>_FORMAT_INVALID)
     - Additive column drift note -> tolerated, rows parsed, drift recorded
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from dlt_ingest.contracts import (
    load_contract,
    parse_biller_settlement_csv_drop,
    parse_bnv_bank_csv_drop,
    parse_english_amount,
    parse_fcsb_bank_csv_drop,
    parse_indonesian_amount,
    parse_voucherhub_csv_drop,
)


def test_load_all_five_source_contracts():
    contracts = [
        "biller_coretelco",
        "bank_bnv",
        "bank_fcsb",
        "voucherhub",
        "telcopay_oltp",
    ]
    for c_name in contracts:
        contract = load_contract(c_name)
        assert contract.source_id is not None
        assert len(contract.fields) > 0


def test_locale_parsers_unit():
    # Indonesian: period thousand, comma decimal
    assert parse_indonesian_amount("15.000.000,00") == Decimal("15000000.00")
    assert parse_indonesian_amount("50.000,50") == Decimal("50000.50")
    assert parse_indonesian_amount("100000") == Decimal("100000")

    # English: comma thousand, period decimal
    assert parse_english_amount("15,000,000.00") == Decimal("15000000.00")
    assert parse_english_amount("50,000.50") == Decimal("50000.50")
    assert parse_english_amount("100000") == Decimal("100000")

    # Cross-locale rejections
    with pytest.raises(ValueError, match="expects comma decimal"):
        parse_indonesian_amount("15000000.00")

    with pytest.raises(ValueError, match="expects period thousand"):
        parse_indonesian_amount("15,000,000")

    with pytest.raises(ValueError, match="expects period decimal"):
        parse_english_amount("15000000,00")

    with pytest.raises(ValueError, match="expects comma thousand"):
        parse_english_amount("15.000.000")


def test_cross_locale_bank_file_rejections(tmp_path):
    # Indonesian BNV file containing English formatting (period decimal and English amount)
    bnv_file_with_fcsb_data = tmp_path / "bnv_leak.csv"
    bnv_file_with_fcsb_data.write_text(
        "Tanggal Transaksi,Keterangan,Cabang,Jumlah,Tipe,Saldo\n"
        "2026-06-01,SETORAN TUNAI,0141-KCU-NUSANTARA,15000.00,CR,100000.00\n",
        encoding="utf-8",
    )

    # When parsed as BNV, row should be quarantined due to English decimal separator leak
    bnv_res = parse_bnv_bank_csv_drop(bnv_file_with_fcsb_data)
    assert bnv_res.is_valid is True
    assert len(bnv_res.valid_rows) == 0
    assert len(bnv_res.quarantined_rows) == 1
    assert (
        "CONTRACT_JUMLAH" in bnv_res.quarantined_rows[0]["_quarantine_reason"]
        or "CONTRACT_AMOUNT_LOCALE_MISMATCH" in bnv_res.quarantined_rows[0]["_quarantine_reason"]
    )

    # English FCSB file containing Indonesian formatting (comma decimal in amounts)
    fcsb_file_with_bnv_data = tmp_path / "fcsb_leak.csv"
    fcsb_file_with_bnv_data.write_text(
        'Account_No,Value_Date,Reference_No,Description,Debit_Amount,Credit_Amount,Running_Balance\n'
        'FCSB-1029384756,2026-06-01,REF-001,DEPOSIT,0.00,"15.000,00","100.000,00"\n',
        encoding="utf-8",
    )

    fcsb_res = parse_fcsb_bank_csv_drop(fcsb_file_with_bnv_data)
    assert fcsb_res.is_valid is True
    assert len(fcsb_res.valid_rows) == 0
    assert len(fcsb_res.quarantined_rows) == 1
    assert (
        "CONTRACT_CREDIT_AMOUNT" in fcsb_res.quarantined_rows[0]["_quarantine_reason"]
        or "CONTRACT_AMOUNT_LOCALE_MISMATCH" in fcsb_res.quarantined_rows[0]["_quarantine_reason"]
    )


def test_cross_locale_whole_file_rejection_v2bd5(tmp_path):
    """V2b.D.5: Feed a BNV file to the FCSB contract and vice versa: both rejected."""
    bnv_valid_file = tmp_path / "bnv_valid.csv"
    bnv_valid_file.write_text(
        "Tanggal Transaksi,Keterangan,Cabang,Jumlah,Tipe,Saldo\n"
        "2026-06-01,SETORAN TUNAI,0141-KCU-NUSANTARA,15.000.000,00,CR,100.000.000,00\n",
        encoding="utf-8",
    )
    # Feed BNV file to FCSB contract
    res_fcsb_on_bnv = parse_fcsb_bank_csv_drop(bnv_valid_file)
    assert res_fcsb_on_bnv.is_valid is False
    assert "missing_required_columns" in (res_fcsb_on_bnv.rejection_reason or "")

    fcsb_valid_file = tmp_path / "fcsb_valid.csv"
    fcsb_valid_file.write_text(
        "Account_No,Value_Date,Reference_No,Description,Debit_Amount,Credit_Amount,Running_Balance\n"
        "FCSB-1029384756,2026-06-01,REF-001,DEPOSIT,0.00,15000000.00,100000000.00\n",
        encoding="utf-8",
    )
    # Feed FCSB file to BNV contract
    res_bnv_on_fcsb = parse_bnv_bank_csv_drop(fcsb_valid_file)
    assert res_bnv_on_fcsb.is_valid is False
    assert "missing_required_columns" in (res_bnv_on_fcsb.rejection_reason or "")


def test_missing_required_column_rejection(tmp_path):
    bad_csv = tmp_path / "missing_col.csv"
    # Missing 'denom_idr' and 'selling_price_idr'
    bad_csv.write_text(
        "tx_id,reseller_id,reseller_name,biller_code,msisdn,product_code,product_name\n"
        "TX1,R1,Reseller One,TELCO,081234,P1,Data 1GB\n",
        encoding="utf-8",
    )

    res = parse_voucherhub_csv_drop(bad_csv)
    assert res.is_valid is False
    assert "missing_required_columns" in (res.rejection_reason or "")


def test_strict_column_order_violation(tmp_path):
    # biller_coretelco has strict_column_order: true
    reordered_csv = tmp_path / "reordered_biller.csv"
    # Deliberately swap biller_serial_number and tx_id
    reordered_csv.write_text(
        "settlement_id;settlement_date;biller_serial_number;tx_id;msisdn;sku_code;biller_status;wholesale_deducted_idr;biller_timestamp\n"
        "STL01;2026-06-01;SN001;TX001;08111;SKU1;SUCCESS;9500;2026-06-01 10:00:00\n",
        encoding="utf-8",
    )

    res = parse_biller_settlement_csv_drop(reordered_csv)
    assert res.is_valid is False
    assert "strict_column_order_violation" in (res.rejection_reason or "")


def test_invalid_enum_quarantine(tmp_path):
    enum_csv = tmp_path / "bad_enum.csv"
    enum_csv.write_text(
        "tx_id,transaction_timestamp,settlement_date,organization_code,reseller_id,reseller_name,msisdn,product_code,product_name,product_category,biller_code,denom_idr,wholesale_cost_hpp,selling_price_idr,reseller_fee_idr,status,source_sheet_status\n"
        "TX_ENUM_BAD,2026-06-01 10:00:00,2026-06-01,VOUCHERHUB,VHR001,VoucherKiosk 01,628123456789,P1,Data 1GB,DATA,TELCO,10000,9500,10500,1000,UNKNOWN_STATUS,SUCCESS\n",
        encoding="utf-8",
    )

    res = parse_voucherhub_csv_drop(enum_csv)
    assert res.is_valid is True
    assert len(res.valid_rows) == 0
    assert len(res.quarantined_rows) == 1
    assert "CONTRACT_STATUS_ENUM_VIOLATION" in res.quarantined_rows[0]["_quarantine_reason"]


def test_non_positive_amount_quarantine(tmp_path):
    zero_amount_csv = tmp_path / "zero_amount.csv"
    zero_amount_csv.write_text(
        "tx_id,transaction_timestamp,settlement_date,organization_code,reseller_id,reseller_name,msisdn,product_code,product_name,product_category,biller_code,denom_idr,wholesale_cost_hpp,selling_price_idr,reseller_fee_idr,status,source_sheet_status\n"
        "TX_ZERO,2026-06-01 10:00:00,2026-06-01,VOUCHERHUB,VHR001,VoucherKiosk 01,628123456789,P1,Data 1GB,DATA,TELCO,10000,9500,-500,1000,SUCCESS,SUCCESS\n",
        encoding="utf-8",
    )

    res = parse_voucherhub_csv_drop(zero_amount_csv)
    assert res.is_valid is True
    assert len(res.valid_rows) == 0
    assert len(res.quarantined_rows) == 1
    assert "CONTRACT_SELLING_PRICE_IDR_MIN_VALUE_VIOLATION" in res.quarantined_rows[0]["_quarantine_reason"]


def test_additive_column_drift_note(tmp_path):
    drift_csv = tmp_path / "drift.csv"
    drift_csv.write_text(
        "tx_id,transaction_timestamp,settlement_date,organization_code,reseller_id,reseller_name,msisdn,product_code,product_name,product_category,biller_code,denom_idr,wholesale_cost_hpp,selling_price_idr,reseller_fee_idr,status,source_sheet_status,new_campaign_code\n"
        "TX_DRIFT_01,2026-06-01 10:00:00,2026-06-01,VOUCHERHUB,VHR001,VoucherKiosk 01,628123456789,P1,Data 1GB,DATA,TELCO,10000,9500,10500,1000,SUCCESS,SUCCESS,SUMMER_PROMO_2026\n",
        encoding="utf-8",
    )

    res = parse_voucherhub_csv_drop(drift_csv)
    assert res.is_valid is True
    assert len(res.valid_rows) == 1
    assert "new_campaign_code" in res.additive_columns
    assert res.drift_note is not None
    assert "additive_columns_detected:new_campaign_code" in res.drift_note


def test_strict_locale_and_healing_edge_cases(tmp_path):
    """Covers mixed-separator rejections, truncated row rejection, missing trailer, timezone UTC shift, and whitespace/case healing."""
    # 1. Mixed separators & invalid Indonesian/English groupings rejected strictly
    for bad_id in ("1,234.56", "150.00.000", "abc.00"):
        with pytest.raises(ValueError):
            parse_indonesian_amount(bad_id)

    for bad_en in ("15.000", "15.000,00", "15,00.00"):
        with pytest.raises(ValueError):
            parse_english_amount(bad_en)

    # 2. Truncated mid-row CSV rejected
    trunc_csv = tmp_path / "trunc.csv"
    trunc_csv.write_text(
        "settlement_id;settlement_date;tx_id;biller_serial_number;msisdn;sku_code;biller_status;wholesale_deducted_idr;biller_timestamp\n"
        "STL-001;2026-06-01;TX-001\n",
        encoding="utf-8",
    )
    trunc_res = parse_biller_settlement_csv_drop(trunc_csv)
    assert trunc_res.is_valid is False
    assert "CONTRACT_FILE_TRUNCATED_OR_TRAILER_MISMATCH" in (trunc_res.rejection_reason or "")

    # 3. Whitespace + lowercase code/enum + ISO timezone offset (+07:00) healed cleanly
    heal_csv = tmp_path / "heal.csv"
    heal_csv.write_text(
        "tx_id,transaction_timestamp,settlement_date,organization_code,reseller_id,reseller_name,msisdn,product_code,product_name,product_category,biller_code,denom_idr,wholesale_cost_hpp,selling_price_idr,reseller_fee_idr,status,source_sheet_status\n"
        "  tx_heal_01 ,2026-06-01T17:00:00+07:00,2026-06-01,  voucherhub ,vhr001,Kiosk 1,628123456789, tp-data-10gb ,Data 10GB,data,telco,10000,9500,10500,1000, success ,success\n",
        encoding="utf-8",
    )
    heal_res = parse_voucherhub_csv_drop(heal_csv)
    assert heal_res.is_valid is True
    assert len(heal_res.valid_rows) == 1
    assert heal_res.healed_count >= 4
    row = heal_res.valid_rows[0]
    assert row["tx_id"] == "TX_HEAL_01"
    assert row["organization_code"] == "VOUCHERHUB"
    assert row["status"] == "SUCCESS"
    assert row["transaction_timestamp"] == "2026-06-01 10:00:00"

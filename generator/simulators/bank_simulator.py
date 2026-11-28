"""
TelcoPay Lakehouse - Source 4: Dual-Format Corporate Bank Statement Simulator
==================================================================================
Generates two structurally distinct corporate bank mutation CSVs per settlement date:
1. `Bank Nusantara Virtual (BNV)` (`data/drops/bank/bnv/bnv_YYYYMMDD.csv`):
   - Indonesian corporate CSV format:
     `Tanggal Transaksi,Keterangan,Cabang,Jumlah,Tipe,Saldo`
   - Uses Indonesian number formatting (`15.000.000,00`, `CR`/`DB`).
2. `First Commercial Settlement Bank (FCSB)` (`data/drops/bank/fcsb/fcsb_YYYYMMDD.csv`):
   - English Corporate MCM CSV format:
     `Account_No,Value_Date,Reference_No,Description,Debit_Amount,Credit_Amount,Running_Balance`
"""

from __future__ import annotations

import csv
import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_BANK_DROP_DIR = REPO_ROOT / "data" / "drops" / "bank"

BNV_HEADERS = ["Tanggal Transaksi", "Keterangan", "Cabang", "Jumlah", "Tipe", "Saldo"]
FCSB_HEADERS = [
    "Account_No",
    "Value_Date",
    "Reference_No",
    "Description",
    "Debit_Amount",
    "Credit_Amount",
    "Running_Balance",
]


def format_indonesian_currency(amount: Decimal) -> str:
    """Formats Decimal(15000000.00) into Indonesian string '15.000.000,00'."""
    quantized = amount.quantize(Decimal("0.01"))
    sign = "-" if quantized < 0 else ""
    abs_val = abs(quantized)
    int_part = int(abs_val)
    frac_part = int((abs_val - Decimal(int_part)) * 100)
    int_formatted = f"{int_part:,}".replace(",", ".")
    return f"{sign}{int_formatted},{frac_part:02d}"


def parse_indonesian_currency(formatted_str: str) -> Decimal:
    """Parses Indonesian currency string '15.000.000,00' back to Decimal('15000000.00')."""
    cleaned = formatted_str.strip().replace(".", "").replace(",", ".")
    return Decimal(cleaned)


def generate_bank_mutation_csvs(
    settlement_date: datetime.date | str,
    partner_topups: list[dict[str, Any]],
    biller_replenishments: list[dict[str, Any]],
    anomaly_mode: str = "NONE",
    output_dir: Path | None = None,
) -> dict[str, Any]:
    """
    Generates both `BNV` (Indonesian CSV) and `FCSB` (English MCM CSV) bank statements
    plus a normalized list of canonical bank mutation records for ClickHouse `raw.bank_mutations`.
    """
    date_str = (
        settlement_date.isoformat()
        if isinstance(settlement_date, datetime.date)
        else str(settlement_date)
    )
    compact_date = date_str.replace("-", "")
    base_dir = output_dir or DEFAULT_BANK_DROP_DIR
    bnv_dir = base_dir / "bnv"
    fcsb_dir = base_dir / "fcsb"
    bnv_dir.mkdir(parents=True, exist_ok=True)
    fcsb_dir.mkdir(parents=True, exist_ok=True)

    bnv_csv_path = bnv_dir / f"bnv_{compact_date}.csv"
    fcsb_csv_path = fcsb_dir / f"fcsb_{compact_date}.csv"

    mode = anomaly_mode.strip().upper()

    bnv_running = Decimal("500000000.00")
    fcsb_running = Decimal("500000000.00")

    bnv_csv_rows: list[dict[str, str]] = []
    fcsb_csv_rows: list[dict[str, str]] = []
    normalized_mutations: list[dict[str, Any]] = []

    # 1. Process Partner Top-Up Credits (CR)
    for idx, topup in enumerate(partner_topups, start=1):
        bank_code = str(topup["bank_code"]).upper()
        partner_code = str(topup["partner_code"])
        partner_name = str(topup.get("partner_name", partner_code)).upper()
        amount = Decimal(str(topup["amount"]))

        if mode == "BANK_DEPOSIT_VARIANCE" and idx == 1:
            amount = amount - Decimal("10000.00")

        ref_no = str(topup.get("reference_id") or f"TOPUP-{bank_code}-{compact_date}-{idx:03d}")

        if bank_code == "BNV":
            bnv_running += amount
            desc = f"TRSF E-BANKING CR TOPUP {partner_code} {partner_name} REF {ref_no}"
            bnv_csv_rows.append(
                {
                    "Tanggal Transaksi": date_str,
                    "Keterangan": desc,
                    "Cabang": "0141-KCU-NUSANTARA",
                    "Jumlah": format_indonesian_currency(amount),
                    "Tipe": "CR",
                    "Saldo": format_indonesian_currency(bnv_running),
                }
            )
            normalized_mutations.append(
                {
                    "mutation_id": f"BNV-CR-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "BNV",
                    "account_no": "BNV-8801928374",
                    "reference_no": ref_no,
                    "description": desc,
                    "direction": "CR",
                    "mutation_category": "PARTNER_TOPUP",
                    "counterparty_code": partner_code,
                    "raw_amount_str": format_indonesian_currency(amount),
                    "amount_idr": Decimal(amount).quantize(Decimal("0.01")),
                    "running_balance_idr": Decimal(bnv_running).quantize(Decimal("0.01")),
                }
            )
        else:
            fcsb_running += amount
            desc = f"MCM/CR/{partner_code}/{partner_name}"
            fcsb_csv_rows.append(
                {
                    "Account_No": "FCSB-1029384756",
                    "Value_Date": date_str,
                    "Reference_No": ref_no,
                    "Description": desc,
                    "Debit_Amount": "0.00",
                    "Credit_Amount": f"{amount:.2f}",
                    "Running_Balance": f"{fcsb_running:.2f}",
                }
            )
            normalized_mutations.append(
                {
                    "mutation_id": f"FCSB-CR-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "FCSB",
                    "account_no": "FCSB-1029384756",
                    "reference_no": ref_no,
                    "description": desc,
                    "direction": "CR",
                    "mutation_category": "PARTNER_TOPUP",
                    "counterparty_code": partner_code,
                    "raw_amount_str": f"{amount:.2f}",
                    "amount_idr": Decimal(amount).quantize(Decimal("0.01")),
                    "running_balance_idr": Decimal(fcsb_running).quantize(Decimal("0.01")),
                }
            )

    # 2. Process Upstream Biller Replenishment Debits (DB)
    for idx, rep in enumerate(biller_replenishments, start=1):
        bank_code = str(rep["bank_code"]).upper()
        biller_code = str(rep["biller_code"])
        amount = Decimal(str(rep["amount"]))
        ref_no = str(rep.get("reference_id") or f"REPLENISH-{bank_code}-{compact_date}-{idx:03d}")

        if bank_code == "BNV":
            bnv_running -= amount
            desc = f"DB BI-FAST REPLENISH {biller_code} REF {ref_no}"
            bnv_csv_rows.append(
                {
                    "Tanggal Transaksi": date_str,
                    "Keterangan": desc,
                    "Cabang": "0141-KCU-NUSANTARA",
                    "Jumlah": format_indonesian_currency(amount),
                    "Tipe": "DB",
                    "Saldo": format_indonesian_currency(bnv_running),
                }
            )
            normalized_mutations.append(
                {
                    "mutation_id": f"BNV-DB-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "BNV",
                    "account_no": "BNV-8801928374",
                    "reference_no": ref_no,
                    "description": desc,
                    "direction": "DB",
                    "mutation_category": "BILLER_REPLENISH",
                    "counterparty_code": biller_code,
                    "raw_amount_str": format_indonesian_currency(amount),
                    "amount_idr": Decimal(amount).quantize(Decimal("0.01")),
                    "running_balance_idr": Decimal(bnv_running).quantize(Decimal("0.01")),
                }
            )
        else:
            fcsb_running -= amount
            desc = f"MCM/DB/REPLENISH/{biller_code}"
            fcsb_csv_rows.append(
                {
                    "Account_No": "FCSB-1029384756",
                    "Value_Date": date_str,
                    "Reference_No": ref_no,
                    "Description": desc,
                    "Debit_Amount": f"{amount:.2f}",
                    "Credit_Amount": "0.00",
                    "Running_Balance": f"{fcsb_running:.2f}",
                }
            )
            normalized_mutations.append(
                {
                    "mutation_id": f"FCSB-DB-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "FCSB",
                    "account_no": "FCSB-1029384756",
                    "reference_no": ref_no,
                    "description": desc,
                    "direction": "DB",
                    "mutation_category": "BILLER_REPLENISH",
                    "counterparty_code": biller_code,
                    "raw_amount_str": f"{amount:.2f}",
                    "amount_idr": Decimal(amount).quantize(Decimal("0.01")),
                    "running_balance_idr": Decimal(fcsb_running).quantize(Decimal("0.01")),
                }
            )

    with bnv_csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=BNV_HEADERS)
        writer.writeheader()
        writer.writerows(bnv_csv_rows)

    with fcsb_csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FCSB_HEADERS)
        writer.writeheader()
        writer.writerows(fcsb_csv_rows)

    return {
        "bnv_csv_path": bnv_csv_path,
        "fcsb_csv_path": fcsb_csv_path,
        "bnv_rows": bnv_csv_rows,
        "fcsb_rows": fcsb_csv_rows,
        "normalized_mutations": normalized_mutations,
    }


def parse_bnv_csv_file(csv_path: Path) -> list[dict[str, Any]]:
    """Parses a Bank Nusantara Virtual (BNV) Indonesian corporate CSV file into canonical mutation dicts."""
    mutations: list[dict[str, Any]] = []
    compact_date = csv_path.stem.replace("bnv_", "")
    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader, start=1):
            date_str = str(row["Tanggal Transaksi"]).strip()
            desc = str(row["Keterangan"]).strip()
            direction = str(row["Tipe"]).strip().upper()
            raw_amt = str(row["Jumlah"]).strip()
            raw_bal = str(row["Saldo"]).strip()
            amt = parse_indonesian_currency(raw_amt).quantize(Decimal("0.01"))
            bal = parse_indonesian_currency(raw_bal).quantize(Decimal("0.01"))
            category = "PARTNER_TOPUP" if direction == "CR" else "BILLER_REPLENISH"
            mutations.append(
                {
                    "mutation_id": f"BNV-{direction}-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "BNV",
                    "account_no": "BNV-8801928374",
                    "reference_no": desc.split("REF ")[-1] if "REF " in desc else f"BNV-REF-{idx:04d}",
                    "description": desc,
                    "direction": direction,
                    "mutation_category": category,
                    "counterparty_code": desc.split()[3] if len(desc.split()) > 3 else "UNKNOWN",
                    "raw_amount_str": raw_amt,
                    "amount_idr": amt,
                    "running_balance_idr": bal,
                }
            )
    return mutations


def parse_fcsb_csv_file(csv_path: Path) -> list[dict[str, Any]]:
    """Parses a First Commercial Settlement Bank (FCSB) English MCM CSV file into canonical mutation dicts."""
    mutations: list[dict[str, Any]] = []
    compact_date = csv_path.stem.replace("fcsb_", "")
    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader, start=1):
            date_str = str(row["Value_Date"]).strip()
            desc = str(row["Description"]).strip()
            debit_val = Decimal(str(row["Debit_Amount"] or 0)).quantize(Decimal("0.01"))
            credit_val = Decimal(str(row["Credit_Amount"] or 0)).quantize(Decimal("0.01"))
            direction = "CR" if credit_val > 0 else "DB"
            amt = credit_val if credit_val > 0 else debit_val
            raw_amt = str(row["Credit_Amount"] if credit_val > 0 else row["Debit_Amount"]).strip()
            category = "PARTNER_TOPUP" if direction == "CR" else "BILLER_REPLENISH"
            mutations.append(
                {
                    "mutation_id": f"FCSB-{direction}-{compact_date}-{idx:04d}",
                    "settlement_date": date_str,
                    "bank_code": "FCSB",
                    "account_no": str(row["Account_No"]).strip(),
                    "reference_no": str(row["Reference_No"]).strip(),
                    "description": desc,
                    "direction": direction,
                    "mutation_category": category,
                    "counterparty_code": desc.split("/")[-1] if "/" in desc else "UNKNOWN",
                    "raw_amount_str": raw_amt,
                    "amount_idr": amt,
                    "running_balance_idr": Decimal(str(row["Running_Balance"] or 0)).quantize(Decimal("0.01")),
                }
            )
    return mutations

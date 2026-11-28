"""
TelcoPay Lakehouse - Source 3: CoreTelco Carrier SFTP Settlement Simulator
===============================================================================
Generates daily upstream carrier SFTP settlement files (`;`-delimited):
  `data/drops/biller/coretelco_settlement_YYYYMMDD.csv`

Columns:
  `settlement_id;settlement_date;tx_id;biller_serial_number;msisdn;sku_code;biller_status;wholesale_deducted_idr;biller_timestamp`

Supports deterministic anomaly injection via `anomaly_mode`:
  - `NONE`: 100% of SUCCESS transactions match CoreTelco settlement rows with 0.00 IDR variance.
  - `MISSING_IN_BILLER`: Omits N transactions from the CoreTelco CSV while marking them SUCCESS in OLTP.
  - `GHOST_BILLER_CHARGE`: Injects an unrecorded CoreTelco deduction (`CTEL-GHOST-*`) not in OLTP.
  - `PRICE_MISMATCH`: Inflates `wholesale_deducted_idr` by +500.00 IDR on selected rows (`HPP_VARIANCE`).
"""

from __future__ import annotations

import csv
import datetime
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_BILLER_DROP_DIR = REPO_ROOT / "data" / "drops" / "biller"

BILLER_CSV_HEADERS = [
    "settlement_id",
    "settlement_date",
    "tx_id",
    "biller_serial_number",
    "msisdn",
    "sku_code",
    "biller_status",
    "wholesale_deducted_idr",
    "biller_timestamp",
]


def generate_biller_settlement_csv(
    settlement_date: datetime.date | str,
    fulfilled_transactions: Iterable[dict[str, Any]],
    anomaly_mode: str = "NONE",
    output_dir: Path | None = None,
    *,
    collect_rows: bool = True,
) -> tuple[Path, list[dict[str, Any]]]:
    """
    Generates a semicolon-delimited `CoreTelco Carrier` settlement CSV for `settlement_date`
    from the iterable of fulfilled transactions across both `TELCOPAY` and `VOUCHERHUB`.
    Set `collect_rows=False` to stream large volumes to disk with O(1) memory footprint.
    """
    date_str = (
        settlement_date.isoformat()
        if isinstance(settlement_date, datetime.date)
        else str(settlement_date)
    )
    compact_date = date_str.replace("-", "")
    target_dir = output_dir or DEFAULT_BILLER_DROP_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    csv_path = target_dir / f"coretelco_settlement_{compact_date}.csv"

    mode = anomaly_mode.strip().upper()
    settlement_rows: list[dict[str, Any]] = []

    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=BILLER_CSV_HEADERS, delimiter=";")
        writer.writeheader()

        idx = 0
        for tx in fulfilled_transactions:
            if str(tx.get("source_sheet_status", "SUCCESS")).upper() != "SUCCESS":
                continue
            idx += 1
            # Anomaly Mode 1: MISSING_IN_BILLER omits the first 2 SUCCESS transactions
            if mode == "MISSING_IN_BILLER" and idx <= 2:
                continue

            base_hpp = Decimal(str(tx["wholesale_cost_hpp"]))
            # Anomaly Mode 2: PRICE_MISMATCH inflates wholesale_deducted_idr by +500.00 IDR on first 3 rows
            if mode == "PRICE_MISMATCH" and idx <= 3:
                deducted_hpp = base_hpp + Decimal("500.00")
            else:
                deducted_hpp = base_hpp

            tx_id = str(tx["tx_id"])
            row_dict = {
                "settlement_id": f"CTEL-STL-{compact_date}-{idx:06d}",
                "settlement_date": date_str,
                "tx_id": tx_id,
                "biller_serial_number": str(tx.get("voucher_code") or f"SN-CTEL-{compact_date}-{idx:06d}"),
                "msisdn": str(tx["msisdn"]),
                "sku_code": str(tx["product_code"]),
                "biller_status": "SETTLED",
                "wholesale_deducted_idr": f"{deducted_hpp:.2f}",
                "biller_timestamp": str(tx["transaction_timestamp"]),
            }
            writer.writerow(row_dict)
            if collect_rows:
                settlement_rows.append(row_dict)

        # Anomaly Mode 3: GHOST_BILLER_CHARGE injects an unrecorded upstream deduction
        if mode == "GHOST_BILLER_CHARGE":
            ghost_row = {
                "settlement_id": f"CTEL-GHOST-{compact_date}-999999",
                "settlement_date": date_str,
                "tx_id": f"GHOST-TX-{compact_date}-999999",
                "biller_serial_number": f"SN-GHOST-{compact_date}-999999",
                "msisdn": "628119999999",
                "sku_code": "TP-DATA-50GB",
                "biller_status": "SETTLED",
                "wholesale_deducted_idr": "184000.00",
                "biller_timestamp": f"{date_str} 23:55:00",
            }
            writer.writerow(ghost_row)
            if collect_rows:
                settlement_rows.append(ghost_row)

    return csv_path, settlement_rows

"""
TelcoPay Lakehouse - Source 5: VoucherHub Reseller Server Simulator
========================================================================
Generates daily CSV drops for the secondary reseller platform (`organization_code = 'VOUCHERHUB'`):
  `data/drops/voucherhub/Report_Transaksi_VoucherHub_YYYYMMDD.csv`

Uses the 13 canonical `VoucherKiosk` resellers (`VHR001`-`VHR013`), maps to canonical
SKUs (`TP-PULSA-*`, `TP-DATA-*`), respects SCD Type 2 Point-in-Time pricing, and posts
4-line compound clearing entries into `telcopay_oltp` (`COA 2115`, `4115`, `5110`, `1130`)
via `LedgerClient`.
"""

from __future__ import annotations

import csv
import datetime
import random
from decimal import Decimal
from pathlib import Path
from typing import Any

from ledger.client import LedgerClient

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_VOUCHERHUB_DROP_DIR = REPO_ROOT / "data" / "drops" / "voucherhub"

VOUCHERHUB_HEADERS = [
    "tx_id",
    "transaction_timestamp",
    "settlement_date",
    "organization_code",
    "reseller_id",
    "reseller_name",
    "msisdn",
    "product_code",
    "product_name",
    "product_category",
    "biller_code",
    "denom_idr",
    "wholesale_cost_hpp",
    "selling_price_idr",
    "reseller_fee_idr",
    "status",
    "source_sheet_status",
    "voucher_serial",
]

VOUCHERHUB_RESELLERS = [
    ("VHR001", "VoucherKiosk 01 (Metro)"),
    ("VHR002", "VoucherKiosk 02 (Metro)"),
    ("VHR003", "VoucherKiosk 03 (Metro)"),
    ("VHR004", "VoucherKiosk 04 (Metro)"),
    ("VHR005", "VoucherKiosk 05 (Metro)"),
    ("VHR006", "VoucherKiosk 06 (Regional)"),
    ("VHR007", "VoucherKiosk 07 (Regional)"),
    ("VHR008", "VoucherKiosk 08 (Regional)"),
    ("VHR009", "VoucherKiosk 09 (Regional)"),
    ("VHR010", "VoucherKiosk 10 (Regional)"),
    ("VHR011", "VoucherKiosk 11 (Wholesale)"),
    ("VHR012", "VoucherKiosk 12 (Wholesale)"),
    ("VHR013", "VoucherKiosk 13 (Wholesale)"),
]


def _resolve_sku_for_timestamp(
    all_products: list[dict[str, Any]],
    sku_code: str,
    ts_str: str,
) -> dict[str, Any]:
    """Resolves the exact SCD2 product version active at timestamp `ts_str`."""
    for p in all_products:
        if str(p["sku_code"]) == sku_code:
            v_from = str(p["valid_from"])
            v_to = p["valid_to"]
            if v_from <= ts_str and (v_to is None or str(v_to) > ts_str):
                return p
    return next((p for p in all_products if str(p["sku_code"]) == sku_code), all_products[0])


def generate_voucherhub_csv(
    settlement_date: datetime.date | str,
    rows_count: int,
    active_skus: list[dict[str, Any]],
    ledger_client: LedgerClient | None = None,
    output_dir: Path | None = None,
    rng_seed: int = 42,
    all_products: list[dict[str, Any]] | None = None,
) -> tuple[Path, list[dict[str, Any]]]:
    """
    Generates a deterministic `VoucherHub` reseller transaction CSV for `settlement_date`
    and optionally posts 4-line compound clearing journal entries to `LedgerClient`.
    """
    date_str = (
        settlement_date.isoformat()
        if isinstance(settlement_date, datetime.date)
        else str(settlement_date)
    )
    compact_date = date_str.replace("-", "")
    target_dir = output_dir or DEFAULT_VOUCHERHUB_DROP_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    csv_path = target_dir / f"Report_Transaksi_VoucherHub_{compact_date}.csv"

    rng = random.Random(f"{rng_seed}-VOUCHERHUB-{date_str}")
    rows: list[dict[str, Any]] = []

    # Power-law Pareto weights for 13 VoucherHub resellers (Tier 1 Metro ~65%, Tier 2 Regional ~23%, Wholesale ~12%)
    reseller_pareto_weights = [1.0 / ((rank + 1) ** 1.15) for rank in range(len(VOUCHERHUB_RESELLERS))]
    hero_sku_codes = {
        "TP-PULSA-5K", "TP-PULSA-10K", "TP-PULSA-25K", "TP-PULSA-50K",
        "TP-DATA-1GB", "TP-DATA-5GB", "TP-DATA-10GB", "CW-PULSA-25K",
    }
    secondary_sku_codes = {
        "TP-PULSA-100K", "TP-DATA-25GB", "CW-DATA-10GB", "TP-DIGI-STREAM", "TP-DIGI-GAME",
    }
    sku_pareto_weights = [
        0.10 if str(s["sku_code"]) in hero_sku_codes
        else (0.03 if str(s["sku_code"]) in secondary_sku_codes else 0.025)
        for s in active_skus
    ]

    if ledger_client is not None:
        batch_items: list[dict[str, Any]] = []
        for idx in range(1, rows_count + 1):
            reseller_id, reseller_name = rng.choices(
                VOUCHERHUB_RESELLERS, weights=reseller_pareto_weights, k=1
            )[0]
            sku = rng.choices(active_skus, weights=sku_pareto_weights, k=1)[0]

            hour = rng.randint(6, 22)
            minute = rng.randint(0, 59)
            second = rng.randint(0, 59)
            ts_str = f"{date_str} {hour:02d}:{minute:02d}:{second:02d}"

            if all_products:
                sku = _resolve_sku_for_timestamp(all_products, str(sku["sku_code"]), ts_str)

            tx_id = f"VH-{compact_date}-{idx:06d}"
            denom = Decimal(str(sku["denom_idr"]))
            hpp = Decimal(str(sku["hpp_biller"]))
            sell_price = Decimal(str(sku["harga_jual"]))
            fee = ((sell_price - hpp) * Decimal("0.20")).quantize(Decimal("0.01"))

            batch_items.append(
                {
                    "tx_id": tx_id,
                    "organization_code": "VOUCHERHUB",
                    "gross_sell_amount": sell_price,
                    "wholesale_cost_hpp": hpp,
                    "idempotency_key": f"IDEM-VH-SALE-{tx_id}",
                    "effective_date": date_str,
                    "partner_code": reseller_id,
                    "biller_code": str(sku["biller_code"]),
                }
            )
            rows.append(
                {
                    "tx_id": tx_id,
                    "transaction_timestamp": ts_str,
                    "settlement_date": date_str,
                    "organization_code": "VOUCHERHUB",
                    "reseller_id": reseller_id,
                    "reseller_name": reseller_name,
                    "msisdn": f"62812{rng.randint(10000000, 99999999)}",
                    "product_code": str(sku["sku_code"]),
                    "product_name": str(sku["product_name"]),
                    "product_category": str(sku["category"]),
                    "biller_code": str(sku["biller_code"]),
                    "denom_idr": f"{denom:.2f}",
                    "wholesale_cost_hpp": f"{hpp:.2f}",
                    "selling_price_idr": f"{sell_price:.2f}",
                    "reseller_fee_idr": f"{fee:.2f}",
                    "status": "SUCCESS",
                    "source_sheet_status": "SUCCESS",
                    "voucher_serial": f"VHSN-{compact_date}-{idx:06d}",
                }
            )
        ledger_client.record_telco_sale_clearing_batch(batch_items)
    else:
        for idx in range(1, rows_count + 1):
            reseller_id, reseller_name = rng.choices(
                VOUCHERHUB_RESELLERS, weights=reseller_pareto_weights, k=1
            )[0]
            sku = rng.choices(active_skus, weights=sku_pareto_weights, k=1)[0]

            hour = rng.randint(6, 22)
            minute = rng.randint(0, 59)
            second = rng.randint(0, 59)
            ts_str = f"{date_str} {hour:02d}:{minute:02d}:{second:02d}"

            if all_products:
                sku = _resolve_sku_for_timestamp(all_products, str(sku["sku_code"]), ts_str)

            tx_id = f"VH-{compact_date}-{idx:06d}"
            denom = Decimal(str(sku["denom_idr"]))
            hpp = Decimal(str(sku["hpp_biller"]))
            sell_price = Decimal(str(sku["harga_jual"]))
            fee = ((sell_price - hpp) * Decimal("0.20")).quantize(Decimal("0.01"))

            rows.append(
                {
                    "tx_id": tx_id,
                    "transaction_timestamp": ts_str,
                    "settlement_date": date_str,
                    "organization_code": "VOUCHERHUB",
                    "reseller_id": reseller_id,
                    "reseller_name": reseller_name,
                    "msisdn": f"62812{rng.randint(10000000, 99999999)}",
                    "product_code": str(sku["sku_code"]),
                    "product_name": str(sku["product_name"]),
                    "product_category": str(sku["category"]),
                    "biller_code": str(sku["biller_code"]),
                    "denom_idr": f"{denom:.2f}",
                    "wholesale_cost_hpp": f"{hpp:.2f}",
                    "selling_price_idr": f"{sell_price:.2f}",
                    "reseller_fee_idr": f"{fee:.2f}",
                    "status": "SUCCESS",
                    "source_sheet_status": "SUCCESS",
                    "voucher_serial": f"VHSN-{compact_date}-{idx:06d}",
                }
            )

    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=VOUCHERHUB_HEADERS)
        writer.writeheader()
        writer.writerows(rows)

    return csv_path, rows

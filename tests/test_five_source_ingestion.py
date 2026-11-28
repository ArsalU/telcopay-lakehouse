"""
TelcoPay Lakehouse - Phase 2 Test Suite: 5-Source Multi-Modal Ingestion & Simulators
=========================================================================================
Verifies:
1. Source 1: TelcoPay Core OLTP (`raw.transactions`) & Double-Entry Ledger (`raw.ledger_postings`).
2. Source 2: SCD Type 2 Master Data FastAPI (`MasterDataService`) & Parquet lookup export
   (`raw.master_products`, `raw.master_partners`, `raw.master_partner_contracts`,
    `raw.catalog_products`, `raw.partner_tiers`).
3. Source 3: CoreTelco Carrier SFTP Settlement CSVs (`raw.biller_settlement`) & anomaly modes
   (`NONE`, `MISSING_IN_BILLER`, `GHOST_BILLER_CHARGE`, `PRICE_MISMATCH`).
4. Source 4: Dual-Bank Statements (`BNV` Indonesian format & `FCSB` English MCM format -> `raw.bank_mutations`).
5. Source 5: VoucherHub Reseller Server CSVs (`raw.voucherhub_transactions`).
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from fastapi.testclient import TestClient

from generator.simulators.bank_simulator import (
    format_indonesian_currency,
    parse_indonesian_currency,
)
from generator.simulators.biller_simulator import generate_biller_settlement_csv
from generator.simulators.master_api_service import app
from scripts.seed_multi_source import execute_clickhouse_sql


def test_source_2_master_api_endpoints_and_scd2_history() -> None:
    """Verifies FastAPI MasterDataService endpoints, 15 canonical SKUs, and SCD2 multi-version history."""
    client = TestClient(app)

    health = client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "healthy"

    # Current-only products = 15 canonical SKUs
    prod_curr = client.get("/api/v1/products?include_history=false").json()
    assert prod_curr["count"] == 15

    # Full SCD2 history = 16 rows (TP-DATA-10GB has v1 and v2)
    prod_hist = client.get("/api/v1/products?include_history=true").json()
    assert prod_hist["count"] == 16
    tp_10gb_versions = [p for p in prod_hist["records"] if p["sku_code"] == "TP-DATA-10GB"]
    assert len(tp_10gb_versions) == 2
    assert tp_10gb_versions[0]["version_num"] == 1
    assert tp_10gb_versions[0]["harga_jual"] == 73000.0
    assert tp_10gb_versions[1]["version_num"] == 2
    assert tp_10gb_versions[1]["harga_jual"] == 74000.0

    # Partners = 8 TELCOPAY B2B partners + 13 VOUCHERHUB resellers = 21 total
    partners = client.get("/api/v1/partners").json()
    assert partners["count"] == 21

    # Contracts with history = 22 rows (PTR_ECOMM_01 ShopAgora has v1 BUCKET_STANDARD and v2 BUCKET_ECOMMERCE)
    contracts = client.get("/api/v1/contracts?include_history=true").json()
    assert contracts["count"] == 22


def test_source_3_biller_simulator_anomaly_modes(tmp_path: Path) -> None:
    """Verifies CoreTelco SFTP semicolon CSV generation across NONE, MISSING_IN_BILLER, GHOST_BILLER_CHARGE, PRICE_MISMATCH."""
    sample_txns = [
        {
            "tx_id": f"TP-20260601-00000{i}",
            "voucher_code": f"SN-00{i}",
            "msisdn": f"62811000000{i}",
            "product_code": "TP-PULSA-25K",
            "wholesale_cost_hpp": Decimal("24250.00"),
            "transaction_timestamp": "2026-06-01 10:00:00",
            "source_sheet_status": "SUCCESS",
        }
        for i in range(1, 6)
    ]

    _, rows_clean = generate_biller_settlement_csv("2026-06-01", sample_txns, "NONE", tmp_path)
    assert len(rows_clean) == 5
    assert sum(Decimal(r["wholesale_deducted_idr"]) for r in rows_clean) == Decimal("121250.00")

    _, rows_missing = generate_biller_settlement_csv("2026-06-01", sample_txns, "MISSING_IN_BILLER", tmp_path)
    assert len(rows_missing) == 3

    _, rows_ghost = generate_biller_settlement_csv("2026-06-01", sample_txns, "GHOST_BILLER_CHARGE", tmp_path)
    assert len(rows_ghost) == 6
    assert any(r["settlement_id"].startswith("CTEL-GHOST-") for r in rows_ghost)

    _, rows_mismatch = generate_biller_settlement_csv("2026-06-01", sample_txns, "PRICE_MISMATCH", tmp_path)
    assert len(rows_mismatch) == 5
    assert sum(Decimal(r["wholesale_deducted_idr"]) for r in rows_mismatch) == Decimal("122750.00")


def test_source_4_indonesian_and_mcm_bank_formatting() -> None:
    """Verifies BNV Indonesian currency formatting ('15.000.000,00') round-trips cleanly."""
    amt = Decimal("15000000.00")
    formatted = format_indonesian_currency(amt)
    assert formatted == "15.000.000,00"
    assert parse_indonesian_currency(formatted) == amt


def test_all_five_sources_landed_in_clickhouse_raw() -> None:
    """Verifies that all 5 sources and lookup tables are populated in ClickHouse `raw.*`."""
    expected_non_empty = {
        "raw.transactions": 100,
        "raw.ledger_postings": 400,
        "raw.master_products": 16,
        "raw.master_partners": 21,
        "raw.master_partner_contracts": 22,
        "raw.master_biller_topup_confirmations": 6,
        "raw.biller_settlement": 100,
        "raw.bank_mutations": 18,
        "raw.voucherhub_transactions": 20,
        "raw.catalog_products": 15,
        "raw.partner_tiers": 21,
    }
    for table_name, min_rows in expected_non_empty.items():
        cnt_str = execute_clickhouse_sql(f"SELECT count() FROM {table_name}")
        cnt = int(cnt_str)
        assert cnt >= min_rows, f"Expected >= {min_rows} rows in {table_name}, found {cnt}"

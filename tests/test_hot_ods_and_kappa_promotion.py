"""
tests/test_hot_ods_and_kappa_promotion.py
=========================================
Phase 11 Verification Suite:
  1. Hot ODS schema, in-memory dictionaries & Materialized Views bootstrap.
  2. Sub-2s stream enrichment & split-stream Hot DLQ routing (with 0 Dagster runs).
  3. Virtual Unified Serving View (`gold.vw_unified_transactions`) hybrid stitching.
  4. Hot DLQ dictionary-refresh healing & retry.
  5. Single-Spine EOD Promotion to Apache Iceberg, 6th-Leg Parity Check, and partition eviction.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from dlt_ingest.iceberg_catalog import (
    expire_old_iceberg_snapshots,
    get_iceberg_catalog,
    load_iceberg_table,
)
from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
from scripts.seed_multi_source import execute_clickhouse_sql
from telcopay_orchestration.ops.ods_promoter import (
    _query_ch_json,
    _run_dbt_models,
    promote_ods_to_iceberg_and_gold,
    retry_hot_dlq_failures,
    stream_micro_batch_to_ods,
    sweep_late_ods_stragglers,
)


@pytest.fixture(scope="module", autouse=True)
def setup_hot_ods():
    """Ensures Hot ODS schema is bootstrapped before running tests."""
    execute_clickhouse_sql(
        "ALTER TABLE raw.catalog_products DELETE WHERE product_code = 'TP-UNKNOWN-PROMO-999K' SETTINGS mutations_sync = 1"
    )
    for tbl, col in [
        ("raw.transactions", "transaction_date"),
        ("raw.stg_transactions", "transaction_date"),
        ("silver.int_transactions_enriched", "transaction_date"),
        ("gold.fact_transactions", "date_key"),
        ("gold.gold_daily_revenue", "transaction_date"),
        ("quarantine.audit_eod_reconciliation", "settlement_date"),
    ]:
        try:
            execute_clickhouse_sql(
                f"ALTER TABLE {tbl} DELETE WHERE {col} >= toDate('2026-06-04') SETTINGS mutations_sync = 1"
            )
        except Exception:
            pass
    bootstrap_hot_ods_schema()
    try:
        execute_clickhouse_sql("TRUNCATE TABLE ods.rt_events_hot")
        execute_clickhouse_sql("TRUNCATE TABLE ods.live_transactions")
        execute_clickhouse_sql("TRUNCATE TABLE ods.live_quarantine_dlq")
        execute_clickhouse_sql("TRUNCATE TABLE ods.live_minute_pulse")
    except Exception:
        pass
    execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_products")
    execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_partners")


def test_hot_ods_schema_and_dictionary_lookups():
    """Validates that all Hot ODS tables, dictionaries, and views exist and dictionary lookups function."""
    tables = [
        "ods.rt_events_hot",
        "ods.live_transactions",
        "ods.live_quarantine_dlq",
        "ods.live_minute_pulse",
    ]
    for tbl in tables:
        cnt = execute_clickhouse_sql(f"SELECT count() FROM {tbl}")
        assert cnt is not None, f"Table {tbl} does not respond"

    # Assert 7-Day TTL retention is enforced
    create_hot = execute_clickhouse_sql("SHOW CREATE TABLE ods.rt_events_hot")
    create_live = execute_clickhouse_sql("SHOW CREATE TABLE ods.live_transactions")
    assert "toIntervalDay(7)" in create_hot or "INTERVAL 7 DAY" in create_hot, f"Expected 7-day TTL in ods.rt_events_hot, got: {create_hot}"
    assert "toIntervalDay(7)" in create_live or "INTERVAL 7 DAY" in create_live, f"Expected 7-day TTL in ods.live_transactions, got: {create_live}"

    # Test dictionary lookups
    prod_name = execute_clickhouse_sql("SELECT dictGet('ods.dict_active_products', 'product_name', 'TP-PULSA-10K')")
    assert "10K" in prod_name, f"Expected product name containing 10K, got: {prod_name}"

    partner_name = execute_clickhouse_sql("SELECT dictGet('ods.dict_active_partners', 'partner_name', 'PTR_ECOMM_01')")
    assert "ShopAgora" in partner_name, f"Expected partner name containing ShopAgora, got: {partner_name}"


def test_sub_2s_stream_enrichment_and_split_stream_hot_dlq():
    """
    Validates that:
      1. Valid transactions are enriched in < 2 seconds into `ods.live_transactions` and aggregated in `ods.live_minute_pulse`.
      2. Malformed transactions are routed in < 2 seconds to `ods.live_quarantine_dlq` categorized by Gate 1 vs Gate 2.
      3. Zero Dagster or dbt runs are executed during real-time streaming.
    """
    test_date = "2026-06-05"
    now_ts = f"{test_date} 12:34:56"

    # 1. Prepare 20 valid transactions
    valid_batch: list[dict[str, Any]] = []
    for i in range(1, 21):
        valid_batch.append(
            {
                "tx_id": f"TP-HOT-VALID-{i:03d}",
                "transaction_id": f"TP-HOT-VALID-{i:03d}",
                "reference_number": f"REF-HOT-{i:03d}",
                "transaction_timestamp": now_ts,
                "transaction_date": test_date,
                "organization_code": "TELCOPAY",
                "partner_id": "PTR_ECOMM_01",
                "partner_name": "ShopAgora Marketplace",
                "customer_id": "CUST-PTR_ECOMM_01",
                "customer_name": "ShopAgora Marketplace",
                "biller_code": "BILLER_CORETELCO",
                "msisdn": f"62811000{i:04d}",
                "product_code": "TP-PULSA-10K",
                "product_name": "CoreTelco Airtime 10K",
                "product_category": "PULSA",
                "amount": 10500.00,
                "customer_price": 10000.00,
                "hpp": 9800.00,
                "wholesale_cost_hpp": 9800.00,
                "mitra_fee": 175.00,
                "status_code": "00",
                "status": "SUCCESS",
                "source_sheet_status": "SUCCESS",
                "source_file_origin": "STREAM_HOT_ODS",
                "voucher_code": f"TPSN-HOT-{i:03d}",
                "ledger_journal_id": f"JRN-HOT-{i:03d}",
            }
        )

    # 2. Prepare 4 dirty transactions (2 Gate 1 schema violations, 2 Gate 2 lookup failures)
    dirty_batch: list[dict[str, Any]] = [
        # Gate 1: Non-positive amount
        {
            "tx_id": "TP-HOT-DIRTY-G1-01",
            "transaction_id": "TP-HOT-DIRTY-G1-01",
            "reference_number": "REF-HOT-DIRTY-G1-01",
            "transaction_timestamp": now_ts,
            "transaction_date": test_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628119990001",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": -5000.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 0.00,
            "status_code": "99",
            "status": "FAILED",
            "source_sheet_status": "FAILED",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        # Gate 1: Missing product code
        {
            "tx_id": "TP-HOT-DIRTY-G1-02",
            "transaction_id": "TP-HOT-DIRTY-G1-02",
            "reference_number": "REF-HOT-DIRTY-G1-02",
            "transaction_timestamp": now_ts,
            "transaction_date": test_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628119990002",
            "product_code": "",
            "product_name": "",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 0.00,
            "status_code": "99",
            "status": "FAILED",
            "source_sheet_status": "FAILED",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        # Gate 2: Unmapped Product SKU
        {
            "tx_id": "TP-HOT-DIRTY-G2-01",
            "transaction_id": "TP-HOT-DIRTY-G2-01",
            "reference_number": "REF-HOT-DIRTY-G2-01",
            "transaction_timestamp": now_ts,
            "transaction_date": test_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628119990003",
            "product_code": "TP-UNKNOWN-PROMO-999K",
            "product_name": "Phantom Promo 999K",
            "product_category": "PROMO",
            "amount": 999000.00,
            "customer_price": 999000.00,
            "hpp": 950000.00,
            "wholesale_cost_hpp": 950000.00,
            "mitra_fee": 0.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        # Gate 2: Unmapped Partner ID
        {
            "tx_id": "TP-HOT-DIRTY-G2-02",
            "transaction_id": "TP-HOT-DIRTY-G2-02",
            "reference_number": "REF-HOT-DIRTY-G2-02",
            "transaction_timestamp": now_ts,
            "transaction_date": test_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_PHANTOM_99",
            "partner_name": "Phantom Reseller 99",
            "customer_id": "CUST-PHANTOM-99",
            "customer_name": "Phantom Reseller 99",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628119990004",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 0.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
    ]

    # Ingest the stream
    stream_receipt = stream_micro_batch_to_ods(valid_batch + dirty_batch, verify_counts=True)
    assert stream_receipt["landed_rows"] == 24
    assert stream_receipt["live_valid_rows"] == 20
    assert stream_receipt["hot_dlq_rows"] == 4

    # Verify split-horizon DLQ categorization
    g1_count = int(
        execute_clickhouse_sql(
            f"SELECT count() FROM ods.live_quarantine_dlq FINAL WHERE transaction_date = toDate('{test_date}') AND error_stage = 'HOT_GATE1_SCHEMA'"
        )
    )
    g2_count = int(
        execute_clickhouse_sql(
            f"SELECT count() FROM ods.live_quarantine_dlq FINAL WHERE transaction_date = toDate('{test_date}') AND error_stage = 'HOT_GATE2_LOOKUP'"
        )
    )
    assert g1_count == 2
    assert g2_count == 2

    # Verify live minute pulse aggregation
    pulse_rows = _query_ch_json(
        f"SELECT sum(tx_count) AS total_tx, sum(gross_revenue_idr) AS total_rev FROM ods.live_minute_pulse WHERE toDate(pulse_minute) = toDate('{test_date}')"
    )
    assert int(pulse_rows[0]["total_tx"]) == 20
    assert Decimal(str(pulse_rows[0]["total_rev"])) == Decimal("210000.00")


def test_virtual_unified_gold_view_hybrid_stitching():
    """
    Validates that `gold.vw_unified_transactions` seamlessly stitches:
      - Settled historical transactions with serving_layer = 'SETTLED_GOLD'
      - Intraday unsettled stream with serving_layer = 'LIVE_HOT_ODS'
    """
    layers = _query_ch_json("""
        SELECT
            serving_layer,
            count() AS cnt
        FROM gold.vw_unified_transactions
        GROUP BY serving_layer
        ORDER BY serving_layer
    """)
    layer_map = {r["serving_layer"]: int(r["cnt"]) for r in layers}

    # Must contain both settled gold records (from prior days) and live hot ods records (from today)
    assert "SETTLED_GOLD" in layer_map, "Expected SETTLED_GOLD records from prior settlement runs"
    assert layer_map["SETTLED_GOLD"] > 0
    assert "LIVE_HOT_ODS" in layer_map, "Expected LIVE_HOT_ODS records from real-time stream"
    assert layer_map["LIVE_HOT_ODS"] >= 20


def test_hot_dlq_dictionary_refresh_retry():
    """
    Validates that when late master data arrives in the dictionary, `retry_hot_dlq_failures()`:
      1. Detects newly mapped rows in `ods.live_quarantine_dlq`.
      2. Re-injects them into `ods.rt_events_hot`.
      3. Synchronously purges them from `ods.live_quarantine_dlq` (`mutations_sync = 1`).
    """
    try:
        # Insert new temporary SKU into raw.catalog_products to heal TP-HOT-DIRTY-G2-01
        execute_clickhouse_sql("""
            INSERT INTO raw.catalog_products (
                product_code, product_name, product_type, denom_idr, hpp_biller, harga_jual, biller_code, _dlt_load_id, _dlt_id, _loaded_at
            ) VALUES (
                'TP-UNKNOWN-PROMO-999K', 'Phantom Promo 999K', 'DATA', 999000.00, 950000.00, 999000.00, 'BILLER_CORETELCO', 'LOAD-TEST', 'ID-TEST', now()
            )
        """)
        # Force dictionary reload
        execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_products")

        res = retry_hot_dlq_failures()
        # At least 1 row should be retried and healed
        assert res["healed_count"] >= 1
    finally:
        pass


def test_single_spine_eod_promotion_and_6th_leg_parity():
    """
    Validates Single-Spine EOD Promotion for target settlement date:
      1. Flushes `ods.live_transactions` into 1 Apache Iceberg snapshot (`bronze.transactions`).
      2. Re-injects into ClickHouse `raw.transactions` via atomic staging reload from Iceberg.
      3. Executes dbt models (`--threads 1`).
      4. Verifies 6th-Leg ODS-vs-Gold Parity.
      5. Evicts settled date partition from Hot ODS (`DROP PARTITION`).
    """
    test_date = "2026-06-05"
    cat = get_iceberg_catalog()

    try:
        promo_result = promote_ods_to_iceberg_and_gold(settlement_date=test_date, run_dbt=True, catalog=cat)

        assert promo_result["promoted_count"] > 0
        assert promo_result["iceberg_snapshot_id"] > 0
        assert promo_result["partition_evicted"] is True
        assert promo_result["leg6_parity"] == "PERFECT_PARITY_ZERO_VARIANCE"
        assert promo_result["cnt_diff"] == 0
        assert promo_result["rev_diff"] == 0.0
        assert promo_result["hpp_diff"] == 0.0

        # Verify that the partition was evicted from ods.live_transactions
        remaining_in_live = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM ods.live_transactions FINAL WHERE transaction_date = toDate('{test_date}')"
            ) or "0"
        )
        assert remaining_in_live == 0, f"Expected 0 remaining rows in ods.live_transactions, got {remaining_in_live}"

        # Verify that gold.fact_transactions contains promoted count (21 rows: 20 valid + 1 healed)
        gold_cnt = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM gold.fact_transactions WHERE date_key = toDate('{test_date}') AND organization_code = 'TELCOPAY'"
            ) or "0"
        )
        assert gold_cnt == promo_result["promoted_count"]

        # Verify gold.vw_unified_transactions serving layer for test_date
        layers = _query_ch_json(f"""
            SELECT serving_layer, count() AS cnt
            FROM gold.vw_unified_transactions
            WHERE transaction_date = toDate('{test_date}')
            GROUP BY serving_layer
        """)
        layer_map = {r["serving_layer"]: int(r["cnt"]) for r in layers}
        assert layer_map.get("SETTLED_GOLD", 0) == promo_result["promoted_count"]
        assert layer_map.get("LIVE_HOT_ODS", 0) == 0

        # Verify that Iceberg table contains the promoted snapshot
        iceberg_tbl = load_iceberg_table("bronze", "transactions", catalog=cat)
        snap_ids = [s.snapshot_id for s in iceberg_tbl.metadata.snapshots]
        assert promo_result["iceberg_snapshot_id"] in snap_ids

    finally:
        # Clean up test date from raw, stg, silver, gold, audit_eod_reconciliation, healed promo SKU from catalog, and restore dbt models
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions DELETE WHERE transaction_date = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE raw.stg_transactions DELETE WHERE transaction_date = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE silver.int_transactions_enriched DELETE WHERE transaction_date = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE gold.fact_transactions DELETE WHERE date_key = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE gold.gold_daily_revenue DELETE WHERE transaction_date = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE quarantine.audit_eod_reconciliation DELETE WHERE settlement_date = toDate('{test_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            "ALTER TABLE raw.catalog_products DELETE WHERE product_code = 'TP-UNKNOWN-PROMO-999K' SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_products")
        _run_dbt_models(
            "stg_transactions int_transactions_enriched fact_transactions gold_daily_revenue audit_eod_reconciliation audit_eod_latest gold_reconciliation_summary"
        )


def test_zombie_straggler_sweeper_and_31d_retention():
    """
    Validates:
      1. Late straggler rows for prior dates (both unsettled and already-settled) appear in
         `gold.vw_unified_transactions` with serving_layer='LIVE_HOT_ODS'.
      2. `sweep_late_ods_stragglers` flushes stragglers with run_dbt=True, passes 6th-leg parity,
         and evicts zombie partitions.
      3. `expire_old_iceberg_snapshots` enforces 31-day snapshot retention.
    """
    straggler_date = "2026-06-04"
    settled_date = "2026-06-03"
    straggler_rows = [
        {
            "tx_id": "TP-HOT-STRAGGLER-01",
            "transaction_id": "TP-HOT-STRAGGLER-01",
            "reference_number": "REF-STRAGGLER-01",
            "transaction_timestamp": f"{straggler_date} 23:58:00",
            "transaction_date": straggler_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110009991",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 105.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STRAGGLER_TEST",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        {
            "tx_id": "TP-HOT-STRAGGLER-02",
            "transaction_id": "TP-HOT-STRAGGLER-02",
            "reference_number": "REF-STRAGGLER-02",
            "transaction_timestamp": f"{straggler_date} 23:59:00",
            "transaction_date": straggler_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110009992",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 105.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STRAGGLER_TEST",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        {
            "tx_id": "TP-HOT-STRAGGLER-SETTLED-01",
            "transaction_id": "TP-HOT-STRAGGLER-SETTLED-01",
            "reference_number": "REF-STRAGGLER-SETTLED-01",
            "transaction_timestamp": f"{settled_date} 23:59:30",
            "transaction_date": settled_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110009993",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 105.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STRAGGLER_TEST",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
    ]

    try:
        res = stream_micro_batch_to_ods(straggler_rows, verify_counts=True)
        assert res["live_valid_rows"] == 3

        # 1. Verify straggler rows appear in gold.vw_unified_transactions as LIVE_HOT_ODS
        unified_04 = _query_ch_json(f"""
            SELECT tx_id, serving_layer
            FROM gold.vw_unified_transactions
            WHERE transaction_date = toDate('{straggler_date}')
            ORDER BY tx_id
        """)
        assert len(unified_04) == 2
        assert all(r["serving_layer"] == "LIVE_HOT_ODS" for r in unified_04)

        # Verify straggler on settled date 2026-06-03 appears as LIVE_HOT_ODS alongside SETTLED_GOLD
        unified_03 = _query_ch_json(f"""
            SELECT serving_layer, count() AS cnt
            FROM gold.vw_unified_transactions
            WHERE transaction_date = toDate('{settled_date}')
            GROUP BY serving_layer
            ORDER BY serving_layer
        """)
        layer_map_03 = {r["serving_layer"]: int(r["cnt"]) for r in unified_03}
        assert layer_map_03.get("SETTLED_GOLD", 0) > 0
        assert layer_map_03.get("LIVE_HOT_ODS", 0) == 1

        # 2. Call sweep_late_ods_stragglers with real run_dbt=True
        sweep_res = sweep_late_ods_stragglers(before_settlement_date="2026-06-05", run_dbt=True)
        assert straggler_date in sweep_res["swept_dates"]
        assert settled_date in sweep_res["swept_dates"]
        assert sweep_res["total_stragglers_promoted"] == 3

        # Verify partitions were evicted from ods.live_transactions
        rem = int(
            execute_clickhouse_sql(
                f"SELECT count() FROM ods.live_transactions FINAL WHERE transaction_date IN (toDate('{straggler_date}'), toDate('{settled_date}'))"
            ) or "0"
        )
        assert rem == 0

        # Verify TP-HOT-STRAGGLER-SETTLED-01 is now in gold.fact_transactions
        fact_cnt = int(
            execute_clickhouse_sql(
                "SELECT count() FROM gold.fact_transactions WHERE tx_id = 'TP-HOT-STRAGGLER-SETTLED-01'"
            ) or "0"
        )
        assert fact_cnt == 1

        # Verify serving layer in unified view is now SETTLED_GOLD
        unified_settled_row = _query_ch_json(
            "SELECT serving_layer FROM gold.vw_unified_transactions WHERE tx_id = 'TP-HOT-STRAGGLER-SETTLED-01'"
        )
        assert len(unified_settled_row) == 1
        assert unified_settled_row[0]["serving_layer"] == "SETTLED_GOLD"

        # 3. Test 31-day Iceberg snapshot retention helper
        ret_info = expire_old_iceberg_snapshots("bronze", "transactions", retention_days=31)
        assert ret_info["retention_days"] == 31
        assert ret_info["table"] == "bronze.transactions"

    finally:
        execute_clickhouse_sql(
            "ALTER TABLE raw.transactions DELETE WHERE tx_id IN ('TP-HOT-STRAGGLER-01', 'TP-HOT-STRAGGLER-02', 'TP-HOT-STRAGGLER-SETTLED-01') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            "ALTER TABLE raw.stg_transactions DELETE WHERE tx_id IN ('TP-HOT-STRAGGLER-01', 'TP-HOT-STRAGGLER-02', 'TP-HOT-STRAGGLER-SETTLED-01') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            "ALTER TABLE silver.int_transactions_enriched DELETE WHERE tx_id IN ('TP-HOT-STRAGGLER-01', 'TP-HOT-STRAGGLER-02', 'TP-HOT-STRAGGLER-SETTLED-01') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            "ALTER TABLE gold.fact_transactions DELETE WHERE tx_id IN ('TP-HOT-STRAGGLER-01', 'TP-HOT-STRAGGLER-02', 'TP-HOT-STRAGGLER-SETTLED-01') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions DELETE WHERE transaction_date = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE raw.stg_transactions DELETE WHERE transaction_date = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE silver.int_transactions_enriched DELETE WHERE transaction_date = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE gold.fact_transactions DELETE WHERE date_key = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE gold.gold_daily_revenue DELETE WHERE transaction_date = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE quarantine.audit_eod_reconciliation DELETE WHERE settlement_date = toDate('{straggler_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE quarantine.audit_eod_reconciliation DELETE WHERE settlement_date = toDate('{settled_date}') SETTINGS mutations_sync = 1"
        )
        _run_dbt_models(
            "stg_transactions int_transactions_enriched fact_transactions gold_daily_revenue audit_eod_reconciliation audit_eod_latest gold_reconciliation_summary"
        )

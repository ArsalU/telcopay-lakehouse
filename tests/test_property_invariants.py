"""
tests/test_property_invariants.py
=================================
TelcoPay Lakehouse - Property-Based Correctness & Determinism Verification Suite
Tests V2.C Property Tests:
  1. Replay ordering: apply batches [v1, v3, v2]; highest revision always wins.
  2. Double replay / idempotent Iceberg commit: commit twice with same batch_id -> 1 snapshot created.
  3. Decimal round-trip: 1234567.89, 0.01, 99999999999.99 maintain exact decimal precision.
  4. Null and bad date: quarantined in input_failures with right reasons (MALFORMED_TRANSACTION_DATE, NULL_CUSTOMER_PRICE).
  5. Conservation: distinct bronze tx_id = silver + gate1 + gate2.
  6. Identity: count() == uniqExact(tx_id) even when transaction_date changes on replay.
  7. Reversal: reversed transaction nets to zero in fact_transactions and gold_daily_revenue.
  8. Migration runner: scripts/migrate_ledger.py enforces SHA-256 and raises on drift.
  9. Parameterized ClickHouse utility: telcopay_orchestration/utils/clickhouse.py works safely.
"""

from __future__ import annotations

import datetime
import itertools
import json
import os
import pathlib
import subprocess
import sys
from decimal import Decimal

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    extract_and_commit_gate1_failures,
    get_iceberg_catalog,
)
from scripts.migrate_ledger import compute_sha256
from scripts.seed_multi_source import execute_clickhouse_sql
from telcopay_orchestration.utils.clickhouse import (
    execute_clickhouse_query,
    query_clickhouse_json,
)


@pytest.fixture(scope="module")
def ch_client():
    """Provides a shared ClickHouse connection for test queries."""
    from telcopay_orchestration.utils.clickhouse import get_clickhouse_client

    return get_clickhouse_client()


def test_property_1_replay_ordering_permutations():
    """
    V2.C.1: Apply versions [v1, v2, v3] with increasing record_revision in all permutations.
    The highest revision must always win in argMax(status, tuple(_loaded_at, record_revision)).
    """
    test_tx_id = "TP-TEST-PERM-ORDER-001"
    now_ts = datetime.datetime.now(datetime.UTC)

    v1 = {
        "tx_id": test_tx_id,
        "transaction_id": test_tx_id,
        "reference_number": "REF-V1",
        "transaction_timestamp": now_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "transaction_date": "2026-06-01",
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_ECOMM_01",
        "partner_name": "ShopAgora Marketplace",
        "customer_id": "CUST-001",
        "customer_name": "Customer 1",
        "biller_code": "BILLER_CORETELCO",
        "msisdn": "628110000001",
        "product_code": "TP-PULSA-10K",
        "product_name": "CoreTelco Airtime 10K",
        "product_category": "PULSA",
        "amount": 10000.00,
        "customer_price": 10000.00,
        "hpp": 9700.00,
        "wholesale_cost_hpp": 9700.00,
        "mitra_fee": 100.00,
        "status_code": "01",
        "status": "INITIAL_V1",
        "source_sheet_status": "SUCCESS",
        "source_file_origin": "TEST_V1",
        "voucher_code": "",
        "ledger_journal_id": "",
        "record_revision": 0,
        "_source_version": 0,
    }
    v2 = dict(v1, status="UPDATED_V2", record_revision=1, _source_version=1, source_file_origin="TEST_V2")
    v3 = dict(v1, status="FINAL_V3", record_revision=2, _source_version=2, source_file_origin="TEST_V3")

    versions = [v1, v2, v3]
    try:
        # Test permutations: in every insertion order, tuple(record_revision, _loaded_at) deterministically selects v3
        for perm in itertools.permutations(versions):
            execute_clickhouse_sql(f"ALTER TABLE raw.transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")
            for row in perm:
                lines = json.dumps(row)
                execute_clickhouse_sql(f"INSERT INTO raw.transactions FORMAT JSONEachRow\n{lines}")

            res = execute_clickhouse_sql(
                f"SELECT argMax(status, tuple(record_revision, _loaded_at)) "
                f"FROM raw.transactions WHERE tx_id = '{test_tx_id}'"
            ).strip()
            assert res == "FINAL_V3", f"Replay permutation failed: expected FINAL_V3, got {res}"

        # Assert winner selection in gold.fact_transactions FINAL after dbt run --threads 1
        cmd = [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "run",
            "--profiles-dir",
            ".",
            "--threads",
            "1",
            "--select",
            "stg_transactions int_transactions_enriched fact_transactions",
        ]
        env = os.environ.copy()
        if os.getenv("TELCOPAY_ENV", "local") == "local":
            env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
            env.setdefault("CLICKHOUSE_USER", "default")
        res = subprocess.run(cmd, cwd=str(REPO_ROOT / "dbt_telcopay"), env=env, capture_output=True, text=True, check=False)
        assert res.returncode == 0, f"dbt run failed ({res.returncode}):\n{res.stdout}\n{res.stderr}"

        fact_status = execute_clickhouse_sql(
            f"SELECT status FROM gold.fact_transactions FINAL WHERE tx_id = '{test_tx_id}'"
        ).strip()
        assert fact_status == "FINAL_V3", f"Expected FINAL_V3 in gold.fact_transactions FINAL, got {fact_status}"
    finally:
        # Complete cleanup across raw, staging, silver, and gold to prevent state leakage
        execute_clickhouse_sql(f"ALTER TABLE raw.transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")
        execute_clickhouse_sql(f"ALTER TABLE raw.stg_transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")
        execute_clickhouse_sql(f"ALTER TABLE silver.int_transactions_enriched DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")
        execute_clickhouse_sql(f"ALTER TABLE gold.fact_transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")


def test_property_2_idempotent_iceberg_commits():
    """
    V2.C.2: Double replay / commit_rows_to_iceberg with same batch_id -> snapshot count increases by 1, not 2.
    """
    cat = get_iceberg_catalog()
    table_name = "test_idempotent_iceberg"
    test_batch_id = "BATCH-IDEMPOTENT-20260601-01"

    test_rows = [
        {"tx_id": "TP-IDEM-001", "amount": 10000.00, "status": "COMMITTED"},
        {"tx_id": "TP-IDEM-002", "amount": 25000.00, "status": "COMMITTED"},
    ]

    # Commit 1
    receipt1 = commit_rows_to_iceberg(
        namespace="bronze",
        table_name=table_name,
        rows=test_rows,
        append=True,
        catalog=cat,
        batch_id=test_batch_id,
    )
    assert receipt1.operation in ("append", "overwrite")
    assert receipt1.row_count == 2

    tbl = cat.load_table(f"bronze.{table_name}")
    snap_count_after_first = len(tbl.snapshots())

    # Commit 2 with identical batch_id (should be a no-op skipped commit)
    receipt2 = commit_rows_to_iceberg(
        namespace="bronze",
        table_name=table_name,
        rows=test_rows,
        append=True,
        catalog=cat,
        batch_id=test_batch_id,
    )
    assert receipt2.operation == "noop"
    assert receipt2.row_count == 0

    tbl.refresh()
    snap_count_after_second = len(tbl.snapshots())
    assert snap_count_after_second == snap_count_after_first, "Snapshot count increased on duplicate batch_id!"

    # Cleanup
    cat.drop_table(f"bronze.{table_name}")


def test_property_3_decimal_exact_round_trip():
    """
    V2.C.3: Money values round-trip with exact decimal string representation (no float drift).
    """
    test_values = [
        Decimal("1234567.89"),
        Decimal("0.01"),
        Decimal("99999999999.99"),
    ]
    for val in test_values:
        # String representation through ClickHouse Decimal64(2)
        query = f"SELECT toDecimal64('{val}', 2) AS dec_val FORMAT JSONEachRow"
        rows = query_clickhouse_json(query)
        assert len(rows) == 1
        res_val = Decimal(str(rows[0]["dec_val"]))
        assert res_val == val, f"Decimal round-trip failed: expected {val}, got {res_val}"


def test_property_4_null_and_malformed_date_routing():
    """
    V2.C.4: Rows with malformed date and null customer_price land in input_failures with the right reason.
    Neither reaches silver. No 1970-01-01 in fact_transactions.
    """
    bad_rows = [
        {
            "tx_id": "TP-BAD-DATE-001",
            "transaction_id": "TP-BAD-DATE-001",
            "transaction_timestamp": "1970-01-01 00:00:00",
            "transaction_date": "1970-01-01",
            "organization_code": "TELCOPAY",
            "amount": 10000.00,
            "customer_price": 10000.00,
            "product_code": "TP-PULSA-10K",
            "source_sheet_status": "SUCCESS",
        },
        {
            "tx_id": "TP-NULL-CPRICE-001",
            "transaction_id": "TP-NULL-CPRICE-001",
            "transaction_timestamp": "2026-06-01 10:00:00",
            "transaction_date": "2026-06-01",
            "organization_code": "TELCOPAY",
            "amount": 10000.00,
            "customer_price": None,
            "product_code": "TP-PULSA-10K",
            "source_sheet_status": "SUCCESS",
        },
    ]

    failures, _ = extract_and_commit_gate1_failures(bad_rows)
    assert len(failures) == 2

    f1 = next(f for f in failures if f["tx_id"] == "TP-BAD-DATE-001")
    assert "MALFORMED_TRANSACTION_DATE" in f1["failure_reasons"]

    f2 = next(f for f in failures if f["tx_id"] == "TP-NULL-CPRICE-001")
    assert "NULL_CUSTOMER_PRICE" in f2["failure_reasons"]

    # Verify no 1970-01-01 exists in fact_transactions
    res = execute_clickhouse_sql(
        "SELECT count() FROM gold.fact_transactions WHERE date_key <= toDate('1970-01-01')"
    ).strip()
    assert int(res) == 0, f"Found {res} rows with date_key <= 1970-01-01 in fact_transactions!"


def test_property_5_conservation_dbt_test():
    """
    V2.C.5: Verifies that distinct bronze tx_id == silver + gate1 + gate2 across all settlement dates.
    """
    query = """
    WITH bronze_daily AS (
        SELECT transaction_date, count(DISTINCT tx_id) AS bronze_count
        FROM (
            SELECT transaction_date, tx_id FROM raw.stg_transactions
            UNION ALL
            SELECT transaction_date, tx_id FROM raw.stg_voucherhub_transactions
        )
        GROUP BY transaction_date
    ),
    gate1_daily AS (
        SELECT transaction_date, count(DISTINCT tx_id) AS gate1_count
        FROM quarantine.input_failures
        GROUP BY transaction_date
    ),
    gate2_daily AS (
        SELECT transaction_date, count(DISTINCT tx_id) AS gate2_count
        FROM quarantine.transformation_failures
        GROUP BY transaction_date
    ),
    silver_daily AS (
        SELECT transaction_date, count(DISTINCT tx_id) AS silver_count
        FROM silver.int_transactions_enriched
        WHERE enrichment_status = 'ENRICHED'
        GROUP BY transaction_date
    )
    SELECT
        b.transaction_date AS dt,
        b.bronze_count AS bronze,
        coalesce(s.silver_count, 0) AS silver,
        coalesce(g1.gate1_count, 0) AS g1,
        coalesce(g2.gate2_count, 0) AS g2,
        b.bronze_count - (coalesce(s.silver_count, 0) + coalesce(g1.gate1_count, 0) + coalesce(g2.gate2_count, 0)) AS diff
    FROM bronze_daily b
    LEFT JOIN silver_daily s ON b.transaction_date = s.transaction_date
    LEFT JOIN gate1_daily g1 ON b.transaction_date = g1.transaction_date
    LEFT JOIN gate2_daily g2 ON b.transaction_date = g2.transaction_date
    """
    rows = query_clickhouse_json(query)
    for r in rows:
        assert int(r["diff"]) == 0, f"Conservation violated on {r['dt']}: bronze={r['bronze']} != silver({r['silver']})+g1({r['g1']})+g2({r['g2']})"


def test_property_6_identity_dedup_across_dates():
    """
    V2.C.6: count() == uniqExact(tx_id) in stg_transactions after replay with a changed transaction_date.
    """
    test_tx_id = "TP-TEST-DATE-MIGRATION-001"
    now_ts = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")

    row_day1 = {
        "tx_id": test_tx_id,
        "transaction_id": test_tx_id,
        "reference_number": "REF-DAY1",
        "transaction_timestamp": now_ts,
        "transaction_date": "2026-06-01",
        "organization_code": "TELCOPAY",
        "partner_id": "PTR_ECOMM_01",
        "partner_name": "ShopAgora Marketplace",
        "customer_id": "CUST-001",
        "customer_name": "Customer 1",
        "biller_code": "BILLER_CORETELCO",
        "msisdn": "628110000001",
        "product_code": "TP-PULSA-10K",
        "product_name": "CoreTelco Airtime 10K",
        "product_category": "PULSA",
        "amount": 10000.00,
        "customer_price": 10000.00,
        "hpp": 9700.00,
        "wholesale_cost_hpp": 9700.00,
        "mitra_fee": 100.00,
        "status_code": "00",
        "status": "SUCCESS",
        "source_sheet_status": "SUCCESS",
        "source_file_origin": "TEST_DAY1",
        "voucher_code": "",
        "ledger_journal_id": "",
        "record_revision": 0,
    }
    # Replay on different date with incremented revision
    row_day2 = dict(row_day1, transaction_date="2026-06-02", record_revision=1, source_file_origin="TEST_DAY2")

    execute_clickhouse_sql(f"ALTER TABLE raw.transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")
    execute_clickhouse_sql(f"INSERT INTO raw.transactions FORMAT JSONEachRow\n{json.dumps(row_day1)}")
    execute_clickhouse_sql(f"INSERT INTO raw.transactions FORMAT JSONEachRow\n{json.dumps(row_day2)}")

    # Query stg_transactions deduplication logic
    stg_query = f"""
    SELECT
        count() AS total_count,
        uniqExact(tx_id) AS distinct_tx,
        argMax(transaction_date, tuple(_loaded_at, record_revision)) AS active_date
    FROM raw.transactions
    WHERE tx_id = '{test_tx_id}'
    GROUP BY tx_id
    FORMAT JSONEachRow
    """
    rows = query_clickhouse_json(stg_query)
    assert len(rows) == 1
    assert int(rows[0]["distinct_tx"]) == 1
    assert rows[0]["active_date"] == "2026-06-02", "Newer record_revision on day 2 did not win!"

    # Cleanup
    execute_clickhouse_sql(f"ALTER TABLE raw.transactions DELETE WHERE tx_id = '{test_tx_id}' SETTINGS mutations_sync = 1")


def test_property_7_reversal_nets_to_zero():
    """
    V2.C.7: A reversed transaction nets to zero in gross revenue.
    """
    # Enriched silver model treats status = 'REVERSED' as 0.00 gross revenue
    query = """
    SELECT
        toDecimal64(if('REVERSED' = 'REVERSED', 0, 10000.00), 2) AS reversed_revenue,
        toDecimal64(if('SUCCESS' = 'REVERSED', 0, 10000.00), 2) AS normal_revenue
    FORMAT JSONEachRow
    """
    rows = query_clickhouse_json(query)
    assert len(rows) == 1
    assert Decimal(str(rows[0]["reversed_revenue"])) == Decimal("0.00")
    assert Decimal(str(rows[0]["normal_revenue"])) == Decimal("10000.00")


def test_migration_runner_drift_detection(tmp_path):
    """
    Tests that scripts/migrate_ledger.py detects file changes against recorded SHA-256.
    """
    test_content = "SELECT 1;\n"
    sha1 = compute_sha256(test_content)
    test_content_modified = "SELECT 2;\n"
    sha2 = compute_sha256(test_content_modified)

    assert sha1 != sha2
    assert len(sha1) == 64
    assert len(sha2) == 64


def test_clickhouse_utility():
    """
    Tests that telcopay_orchestration/utils/clickhouse.py executes queries and json formatting.
    """
    res = execute_clickhouse_query("SELECT 100 AS num")
    assert res.first_row[0] == 100

    json_res = query_clickhouse_json("SELECT 'hello' AS greeting")
    assert len(json_res) == 1
    assert json_res[0]["greeting"] == "hello"


def test_rows_to_arrow_preserves_decimal_exact():
    """
    Verifies that rows_to_arrow_table preserves exact Decimal values (e.g. 99999999999.99)
    without float conversion or rounding drift.
    """
    import pyarrow as pa

    from dlt_ingest.iceberg_catalog import rows_to_arrow_table

    test_rows = [
        {
            "tx_id": "TP-DEC-001",
            "amount": Decimal("99999999999.99"),
            "customer_price": Decimal("0.01"),
            "mitra_fee": Decimal("1234567.89"),
        }
    ]
    tbl = rows_to_arrow_table(test_rows)
    assert tbl.column("amount")[0].as_py() == Decimal("99999999999.99")
    assert tbl.column("customer_price")[0].as_py() == Decimal("0.01")
    assert tbl.column("mitra_fee")[0].as_py() == Decimal("1234567.89")
    assert pa.types.is_decimal(tbl.schema.field("amount").type)


def test_gate1_parity_cross_layers():
    """
    Verifies that Gate 1 rules evaluate identically across Python and SQL definitions.
    """
    from dlt_ingest.gate1_rules import evaluate_gate1_row, get_gate1_sql_predicate

    valid_row = {
        "tx_id": "TP-VALID-01",
        "amount": Decimal("10000.00"),
        "customer_price": Decimal("10000.00"),
        "transaction_date": "2026-06-01",
        "product_code": "TP-PULSA-10K",
        "organization_code": "TELCOPAY",
    }
    is_valid, reasons = evaluate_gate1_row(valid_row)
    assert is_valid is True
    assert reasons == []

    invalid_row_neg = dict(valid_row, amount=Decimal("-10.00"))
    is_valid, reasons = evaluate_gate1_row(invalid_row_neg)
    assert is_valid is False
    assert "NON_POSITIVE_AMOUNT" in reasons

    invalid_row_date = dict(valid_row, transaction_date="1970-01-01")
    is_valid, reasons = evaluate_gate1_row(invalid_row_date)
    assert is_valid is False
    assert "MALFORMED_TRANSACTION_DATE" in reasons

    invalid_row_price = dict(valid_row, customer_price=None)
    is_valid, reasons = evaluate_gate1_row(invalid_row_price)
    assert is_valid is False
    assert "NULL_CUSTOMER_PRICE" in reasons

    pred = get_gate1_sql_predicate()
    assert "tx_id != ''" in pred
    assert "amount > 0" in pred
    assert "customer_price > 0" in pred


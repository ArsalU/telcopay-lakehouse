"""
tests/test_wap_three_tiers.py
=============================
Unit and integration tests for Task 2b.3 - Write-Audit-Publish (WAP) & Three DQ Tiers.
Validates:
  1. Reviewer-locked Tier-3 threshold constants match specification.
  2. Statistical MAD and sum drift math on 7-day steady history produces 0 false positives.
  3. Pre-publish audit failure leaves live table byte-identical (data moved to __held, manifest HELD).
  4. Manual release op promotes __held into live table via REPLACE PARTITION and updates manifest to PUBLISHED.
"""

from __future__ import annotations

import uuid

from dlt_ingest.manifest import bootstrap_manifest_schema, execute_clickhouse_sql, get_latest_manifest_records_for_date
from dlt_ingest.wap_audit import (
    TIER3_MAD_K,
    TIER3_MAX_SUM_DRIFT_PCT,
    TIER3_MIN_HISTORY_DAYS,
    TIER3_MIN_REL_BAND,
    TIER3_WINDOW_DAYS,
    audit_staging_partition,
    compute_median_and_mad,
)
from telcopay_orchestration.ops.wap_release import release_held_partition


def test_tier3_named_constants():
    assert TIER3_WINDOW_DAYS == 7
    assert TIER3_MIN_HISTORY_DAYS == 5
    assert TIER3_MAD_K == 4.0
    assert TIER3_MIN_REL_BAND == 0.10
    assert TIER3_MAX_SUM_DRIFT_PCT == 0.25


def test_compute_median_and_mad():
    values = [500.0, 502.0, 498.0, 500.0, 501.0, 499.0, 500.0]
    med, mad = compute_median_and_mad(values)
    assert med == 500.0
    assert mad <= 2.0


def test_steady_state_7_day_clean_run_zero_false_positives(monkeypatch):
    # Mock trailing history for 7 clean days: 500 rows, 50M IDR sum
    fake_history = [
        {"day_str": f"2026-05-{24 + i:02d}", "row_count": 500, "daily_sum": 50000000.0}
        for i in range(7)
    ]
    monkeypatch.setattr("dlt_ingest.wap_audit.get_trailing_daily_history", lambda *args, **kwargs: fake_history)

    # Mock stage query returning 500 rows and 50M IDR
    def mock_sql(sql):
        if "stage_count" in sql:
            return '{"stage_count": 500, "stage_sum": 50000000.0}'
        return ""

    monkeypatch.setattr("dlt_ingest.wap_audit.execute_clickhouse_sql", mock_sql)

    passed, reason = audit_staging_partition(
        live_table_full_name="raw.transactions",
        staging_table_full_name="raw.transactions__staging",
        partition_val="20260601",
        date_col="transaction_date",
        amount_col="amount",
    )

    assert passed is True
    assert reason is None


def test_count_outlier_audit_failure(monkeypatch):
    fake_history = [
        {"day_str": f"2026-05-{24 + i:02d}", "row_count": 500, "daily_sum": 50000000.0}
        for i in range(7)
    ]
    monkeypatch.setattr("dlt_ingest.wap_audit.get_trailing_daily_history", lambda *args, **kwargs: fake_history)

    # Staged count is 5,000 (10x spike)
    monkeypatch.setattr(
        "dlt_ingest.wap_audit.execute_clickhouse_sql",
        lambda sql: '{"stage_count": 5000, "stage_sum": 500000000.0}' if "stage_count" in sql else "",
    )

    passed, reason = audit_staging_partition(
        live_table_full_name="raw.transactions",
        staging_table_full_name="raw.transactions__staging",
        partition_val="20260601",
        date_col="transaction_date",
        amount_col="amount",
    )

    assert passed is False
    assert reason is not None
    assert "row_count_outlier" in reason


def test_monetary_sum_drift_audit_failure(monkeypatch):
    fake_history = [
        {"day_str": f"2026-05-{24 + i:02d}", "row_count": 500, "daily_sum": 50000000.0}
        for i in range(7)
    ]
    monkeypatch.setattr("dlt_ingest.wap_audit.get_trailing_daily_history", lambda *args, **kwargs: fake_history)

    # Row count normal (500), but sum is 100M IDR (+100% drift vs 25% max)
    monkeypatch.setattr(
        "dlt_ingest.wap_audit.execute_clickhouse_sql",
        lambda sql: '{"stage_count": 500, "stage_sum": 100000000.0}' if "stage_count" in sql else "",
    )

    passed, reason = audit_staging_partition(
        live_table_full_name="raw.transactions",
        staging_table_full_name="raw.transactions__staging",
        partition_val="20260601",
        date_col="transaction_date",
        amount_col="amount",
    )

    assert passed is False
    assert reason is not None
    assert "sum_drift_exceeded" in reason


def test_wap_publish_and_release_flow():
    """Integration test using ephemeral tables to verify REPLACE PARTITION and release op."""
    suffix = uuid.uuid4().hex[:6]
    live_tbl = f"raw.wap_test_{suffix}"
    held_tbl = f"raw.wap_test_{suffix}__held"

    # Setup tables
    execute_clickhouse_sql(f"""
        CREATE TABLE IF NOT EXISTS {live_tbl} (
            id UInt64,
            dt Date,
            amount Float64
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(dt)
        ORDER BY (id)
    """)
    execute_clickhouse_sql(f"""
        CREATE TABLE IF NOT EXISTS {held_tbl} AS {live_tbl}
    """)

    try:
        # Populate live with 1 baseline row
        execute_clickhouse_sql(f"INSERT INTO {live_tbl} VALUES (1, '2026-06-01', 100.0)")
        init_checksum = execute_clickhouse_sql(f"SELECT count(), sum(amount) FROM {live_tbl}")

        # Populate held table with new data
        execute_clickhouse_sql(f"INSERT INTO {held_tbl} VALUES (2, '2026-06-01', 200.0), (3, '2026-06-01', 300.0)")

        # Verify live table is still untouched
        mid_checksum = execute_clickhouse_sql(f"SELECT count(), sum(amount) FROM {live_tbl}")
        assert mid_checksum == init_checksum

        # Execute release op
        res = release_held_partition(
            raw_table_full_name=live_tbl,
            partition_val="20260601",
            source="wap_test",
            sha256="1" * 64,
        )

        assert res["rows_promoted"] == 2
        assert res["status"] == "PUBLISHED"

        # Verify live table now has the new partition (rows 2 and 3, sum 500.0)
        post_checksum = execute_clickhouse_sql(f"SELECT count(), sum(amount) FROM {live_tbl}")
        assert "2\t500" in post_checksum

        # Verify held table is clean
        held_count = execute_clickhouse_sql(f"SELECT count() FROM {held_tbl}")
        assert int(held_count) == 0

    finally:
        execute_clickhouse_sql(f"DROP TABLE IF EXISTS {live_tbl}")
        execute_clickhouse_sql(f"DROP TABLE IF EXISTS {held_tbl}")


def test_live_wap_7_day_baseline_clean_spike_hold_and_release():
    """Unmocked ClickHouse end-to-end WAP Tier-3 test across baseline, clean pass, 10x spike hold, and partition-scoped release."""
    import datetime

    bootstrap_manifest_schema()
    suffix = uuid.uuid4().hex[:6]
    live_tbl = f"raw.wap_live_{suffix}"
    stage_tbl = f"{live_tbl}__staging"
    held_tbl = f"{live_tbl}__held"
    src_name = f"wap_live_src_{suffix}"

    ddl = """
        CREATE TABLE IF NOT EXISTS {tbl} (
            tx_id String,
            transaction_date Date,
            amount Decimal(18, 2)
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(transaction_date)
        ORDER BY (transaction_date, tx_id)
    """
    execute_clickhouse_sql(ddl.format(tbl=live_tbl))
    execute_clickhouse_sql(ddl.format(tbl=stage_tbl))
    execute_clickhouse_sql(ddl.format(tbl=held_tbl))

    try:
        # 1. Seed 7 clean trailing baseline days (100 rows/day @ 100.00 = 10,000.00/day)
        base_lines = []
        for day_offset in range(7):
            d_str = (datetime.date(2026, 5, 25) + datetime.timedelta(days=day_offset)).isoformat()
            for idx in range(100):
                base_lines.append(f'{{"tx_id": "BASE-{day_offset}-{idx}", "transaction_date": "{d_str}", "amount": "100.00"}}')
        execute_clickhouse_sql(f"INSERT INTO {live_tbl} FORMAT JSONEachRow\n" + "\n".join(base_lines))

        # 2. Clean Day 8 (2026-06-01, 102 rows @ 100.00) passes Tier-3 and promotes cleanly
        day8_lines = [
            f'{{"tx_id": "D8-{idx}", "transaction_date": "2026-06-01", "amount": "100.00"}}'
            for idx in range(102)
        ]
        execute_clickhouse_sql(f"INSERT INTO {stage_tbl} FORMAT JSONEachRow\n" + "\n".join(day8_lines))
        passed_d8, reason_d8 = audit_staging_partition(
            live_table_full_name=live_tbl,
            staging_table_full_name=stage_tbl,
            partition_val="20260601",
            date_col="transaction_date",
            amount_col="amount",
        )
        assert passed_d8 is True, f"Clean Day 8 unexpectedly failed WAP audit: {reason_d8}"
        execute_clickhouse_sql(f"ALTER TABLE {live_tbl} REPLACE PARTITION '20260601' FROM {stage_tbl}")
        execute_clickhouse_sql(f"TRUNCATE TABLE {stage_tbl}")

        # 3. Day 9 10x Spike (2026-06-02, 1000 rows) + unrelated held partition (2026-06-03, 5 rows)
        day9_lines = [
            f'{{"tx_id": "D9-{idx}", "transaction_date": "2026-06-02", "amount": "100.00"}}'
            for idx in range(1000)
        ]
        execute_clickhouse_sql(f"INSERT INTO {stage_tbl} FORMAT JSONEachRow\n" + "\n".join(day9_lines))
        passed_d9, reason_d9 = audit_staging_partition(
            live_table_full_name=live_tbl,
            staging_table_full_name=stage_tbl,
            partition_val="20260602",
            date_col="transaction_date",
            amount_col="amount",
        )
        assert passed_d9 is False
        assert reason_d9 is not None and "row_count_outlier" in reason_d9

        # Simulate WAP hold into __held alongside another unrelated held partition '20260603'
        execute_clickhouse_sql(
            f"INSERT INTO {held_tbl} SELECT * FROM {stage_tbl} WHERE toString(toYYYYMMDD(transaction_date)) = '20260602'"
        )
        execute_clickhouse_sql(
            f"INSERT INTO {held_tbl} VALUES ('OTHER-1', '2026-06-03', 100.00), ('OTHER-2', '2026-06-03', 100.00)"
        )
        execute_clickhouse_sql(f"TRUNCATE TABLE {stage_tbl}")

        # Live table MUST NOT contain any 2026-06-02 rows while held
        live_d9_cnt = int(execute_clickhouse_sql(f"SELECT count() FROM {live_tbl} WHERE transaction_date = '2026-06-02'"))
        assert live_d9_cnt == 0

        # 4. Release ONLY 20260602 -> live has 1000 rows for 2026-06-02, held still keeps 2026-06-03 intact, manifest is PUBLISHED
        from dlt_ingest.manifest import record_manifest_entry

        spike_sha = "a" * 64
        record_manifest_entry(
            source=src_name,
            file_name=f"{src_name}_20260602.parquet",
            file_date="2026-06-02",
            sha256=spike_sha,
            row_count=1000,
            trailer_count=None,
            status="HELD",
            reason=reason_d9,
        )
        rel = release_held_partition(live_tbl, "20260602", source=src_name)
        assert rel["rows_promoted"] == 1000
        assert int(execute_clickhouse_sql(f"SELECT count() FROM {live_tbl} WHERE transaction_date = '2026-06-02'")) == 1000
        assert int(execute_clickhouse_sql(f"SELECT count() FROM {held_tbl} WHERE transaction_date = '2026-06-02'")) == 0
        assert int(execute_clickhouse_sql(f"SELECT count() FROM {held_tbl} WHERE transaction_date = '2026-06-03'")) == 2

        recs = get_latest_manifest_records_for_date(src_name, "2026-06-02")
        assert any(r["status"] == "PUBLISHED" and r["sha256"] == spike_sha for r in recs)
    finally:
        execute_clickhouse_sql(f"DROP TABLE IF EXISTS {live_tbl}")
        execute_clickhouse_sql(f"DROP TABLE IF EXISTS {stage_tbl}")
        execute_clickhouse_sql(f"DROP TABLE IF EXISTS {held_tbl}")

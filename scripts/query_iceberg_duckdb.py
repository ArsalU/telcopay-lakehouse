#!/usr/bin/env python3
"""
scripts/query_iceberg_duckdb.py
===============================
TelcoPay Lakehouse - Open Lakehouse Verification Script (Item 3.3 / V3.F)

Proves the openness of the lakehouse by querying the authoritative
Apache Iceberg Bronze table (`bronze.transactions`) using genuine DuckDB `iceberg_scan()`
and verifying exact row count and revenue parity against ClickHouse `raw.transactions`
for a specified settlement `--date`.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import sys
from decimal import Decimal

# Ensure repository root is on sys.path
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import duckdb

from dlt_ingest.iceberg_catalog import _require_or_local_default, get_iceberg_catalog
from telcopay_orchestration.utils.clickhouse import execute_clickhouse_query


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query bronze.transactions with DuckDB iceberg_scan and verify ClickHouse parity.")
    parser.add_argument("--date", default="2026-06-01", help="Target settlement date (YYYY-MM-DD)")
    parser.add_argument("--tolerance", type=float, default=0.01, help="Parity tolerance in IDR")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    target_date = args.date
    tolerance = Decimal(str(args.tolerance))

    print("=" * 80)
    print(f"  TELCOPAY LAKEHOUSE - DUCKDB ICEBERG OPENNESS VERIFICATION ({target_date})")
    print("=" * 80)

    # 1. Query ClickHouse raw.transactions
    print(f"\n[1/3] Querying ClickHouse `raw.transactions` for date {target_date}...")
    ch_res = execute_clickhouse_query(
        f"""
        SELECT
            count() AS cnt,
            toDecimal64(ifNull(sum(amount), 0), 2) AS rev
        FROM raw.transactions
        WHERE transaction_date = toDate('{target_date}')
        """
    )
    ch_rows = ch_res.result_rows if hasattr(ch_res, "result_rows") else ch_res
    ch_cnt = int(ch_rows[0][0]) if ch_rows else 0
    ch_rev = Decimal(str(ch_rows[0][1])) if ch_rows else Decimal("0.00")
    print(f"      ClickHouse Raw : Count = {ch_cnt:,} | Total Amount = {ch_rev:,.2f} IDR")

    # 2. Query Apache Iceberg table directly via DuckDB iceberg_scan()
    print("\n[2/3] Querying Apache Iceberg `bronze.transactions` on MinIO/S3 via DuckDB iceberg_scan()...")
    cat = get_iceberg_catalog()
    table_ident = "bronze.transactions"
    if not cat.table_exists(table_ident):
        print(f"      [FAIL] Iceberg table {table_ident} does not exist in catalog.")
        return 1

    tbl = cat.load_table(table_ident)
    metadata_location = tbl.metadata_location

    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
    raw_endpoint = os.environ.get("S3_ENDPOINT", os.environ.get("AWS_ENDPOINT_URL", "127.0.0.1:9000"))
    use_ssl = "false"
    if raw_endpoint.startswith("https://"):
        s3_endpoint = raw_endpoint[8:]
        use_ssl = "true"
    elif raw_endpoint.startswith("http://"):
        s3_endpoint = raw_endpoint[7:]
        use_ssl = "false"
    else:
        s3_endpoint = raw_endpoint
        use_ssl = "true" if os.environ.get("S3_USE_SSL", "false").lower() in ("true", "1") else "false"
    s3_endpoint = s3_endpoint.rstrip("/")

    con = duckdb.connect(":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute(f"""
        SET s3_endpoint = '{s3_endpoint}';
        SET s3_url_style = 'path';
        SET s3_use_ssl = {use_ssl};
        SET s3_access_key_id = '{access_key}';
        SET s3_secret_access_key = '{secret_key}';
    """)

    duck_query = f"""
    SELECT
        count(*) AS cnt,
        COALESCE(sum(CAST(amount AS DECIMAL(18, 2))), 0.00) AS rev
    FROM iceberg_scan('{metadata_location}')
    WHERE CAST(transaction_date AS VARCHAR) = '{target_date}'
    """
    duck_res = con.execute(duck_query).fetchone()
    iceberg_cnt = int(duck_res[0])
    iceberg_rev = Decimal(str(duck_res[1])) if duck_res[1] is not None else Decimal("0.00")

    engine_used = f"DuckDB v{duckdb.__version__} (iceberg_scan)"
    print(f"      Engine Used    : {engine_used}")
    print(f"      Iceberg Bronze : Count = {iceberg_cnt:,} | Total Amount = {iceberg_rev:,.2f} IDR")

    # 3. Verify Parity
    print("\n[3/3] Cross-Engine Parity Verification:")
    cnt_diff = abs(ch_cnt - iceberg_cnt)
    rev_diff = abs(ch_rev - iceberg_rev)

    print(f"      Count Variance   : {cnt_diff} records")
    print(f"      Revenue Variance : {rev_diff:,.2f} IDR (tolerance: {tolerance} IDR)")

    if cnt_diff == 0 and rev_diff <= tolerance:
        print(f"\n>>> [PASS] PERFECT PARITY: DuckDB iceberg_scan matches ClickHouse Raw for {target_date} <<<\n")
        return 0
    else:
        print(f"\n>>> [FAIL] PARITY VIOLATION between Iceberg and ClickHouse Raw for {target_date} <<<\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())

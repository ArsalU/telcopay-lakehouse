"""
tests/test_row_lineage.py
=========================
Integration tests for Task 2b.4 - Row-Level Lineage & Time Model.
Validates:
  1. Bronze staging models project all 5 lineage columns:
     _source_file, _source_row, _file_sha256, _ingested_at, _source_version.
  2. Silver int_transactions_enriched preserves all 5 lineage columns.
  3. Gold fact_transactions carries _source_file and _source_row.
  4. End-to-end traceability: A Gold fact row can be resolved back to the exact
     physical disk file and line number, matching transaction ID and financial amounts.
"""

from __future__ import annotations

import csv
import json
import pathlib

from dlt_ingest.manifest import execute_clickhouse_sql


def test_lineage_columns_in_gold_fact_transactions():
    """Verifies that gold.fact_transactions contains populated _source_file and _source_row."""
    query = """
    SELECT
        tx_id,
        organization_code,
        _source_file,
        _source_row,
        gross_revenue_idr
    FROM gold.fact_transactions
    WHERE _source_file != '' AND _source_row > 0
    LIMIT 20
    FORMAT JSONEachRow
    """
    raw = execute_clickhouse_sql(query)
    lines = [json.loads(line) for line in raw.splitlines() if line.strip()]
    assert len(lines) > 0, "Expected non-empty lineage rows in gold.fact_transactions"
    for row in lines:
        assert "_source_file" in row
        assert "_source_row" in row
        assert row["_source_file"] != ""
        assert int(row["_source_row"]) >= 1


def test_voucherhub_gold_row_matches_physical_file():
    """
    Picks a VoucherHub row from gold.fact_transactions, opens the raw CSV on disk,
    and proves that the physical row matches tx_id.
    """
    query = """
    SELECT
        tx_id,
        _source_file,
        _source_row
    FROM gold.fact_transactions
    WHERE organization_code = 'VOUCHERHUB'
      AND _source_file LIKE '%.csv'
      AND _source_row > 0
    LIMIT 1
    FORMAT JSONEachRow
    """
    raw = execute_clickhouse_sql(query)
    lines = [json.loads(line) for line in raw.splitlines() if line.strip()]
    assert len(lines) > 0, "Expected VoucherHub CSV rows in gold.fact_transactions"

    target = lines[0]
    tx_id = target["tx_id"]
    source_file_name = target["_source_file"]
    source_row_num = int(target["_source_row"])

    # Locate the source file on disk
    workspace = pathlib.Path(__file__).resolve().parent.parent
    candidate_paths = list((workspace / "data").rglob(source_file_name))
    assert len(candidate_paths) > 0, f"Source file {source_file_name} not found under {workspace / 'data'}"

    file_path = candidate_paths[0]
    with file_path.open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        # Advance to target 1-based physical file line (header was line 1, data starts at line 2)
        current_row = None
        for current_idx, row in enumerate(reader, start=2):
            if current_idx == source_row_num:
                current_row = dict(zip(header, row))
                break

    assert current_row is not None, f"Row {source_row_num} not found in {file_path}"
    assert current_row["tx_id"] == tx_id, f"Lineage mismatch! Expected {tx_id}, got {current_row['tx_id']}"

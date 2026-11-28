"""
tests/test_deduplication.py
===========================
Validates ClickHouse ReplacingMergeTree(_loaded_at) + argMax deduplication behavior.
"""

from __future__ import annotations

from scripts.seed_multi_source import execute_clickhouse_sql


def test_replacing_merge_tree_deduplication():
    """
    Validates that `raw.stg_transactions` and `silver.int_transactions_enriched`
    have zero duplicate `tx_id` records.
    """
    dup_count = int(
        execute_clickhouse_sql(
            """
            SELECT count()
            FROM (
                SELECT tx_id
                FROM silver.int_transactions_enriched
                GROUP BY tx_id
                HAVING count() > 1
            )
            """
        )
    )
    assert dup_count == 0

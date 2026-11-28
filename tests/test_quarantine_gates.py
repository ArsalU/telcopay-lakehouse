"""
tests/test_quarantine_gates.py
==============================
Validates Gate 1 (`quarantine.input_failures`) and Gate 2 (`quarantine.transformation_failures`)
routing and Gold clean-only invariants.
"""

from __future__ import annotations

from scripts.seed_multi_source import execute_clickhouse_sql


def test_gate1_and_gate2_clean_baseline_and_gold_match():
    """
    Verifies that under clean seeded data:
      - `quarantine.input_failures` has 0 unintended rows
      - `quarantine.transformation_failures` has 0 unintended rows
      - `gold.fact_transactions` count equals `silver.int_transactions_enriched` ENRICHED count
      - Injected fault rows (TP-FAULT-*) are safely quarantined and never leak into Gold.
    """
    gate1_unintended = int(
        execute_clickhouse_sql("SELECT count() FROM quarantine.input_failures WHERE tx_id NOT LIKE 'TP-FAULT-%'")
    )
    gate2_unintended = int(
        execute_clickhouse_sql("SELECT count() FROM quarantine.transformation_failures WHERE tx_id NOT LIKE 'TP-FAULT-%'")
    )
    silver_enriched = int(
        execute_clickhouse_sql("SELECT count() FROM silver.int_transactions_enriched WHERE enrichment_status = 'ENRICHED'")
    )
    gold_fact = int(execute_clickhouse_sql("SELECT count() FROM gold.fact_transactions"))

    assert gate1_unintended == 0
    assert gate2_unintended == 0
    assert silver_enriched > 0
    assert gold_fact == silver_enriched

    # Verify that synthetic fault rows never enter Gold
    dirty_in_gold = int(
        execute_clickhouse_sql("SELECT count() FROM gold.fact_transactions WHERE tx_id LIKE 'TP-FAULT-%'")
    )
    assert dirty_in_gold == 0

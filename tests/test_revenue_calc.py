"""
tests/test_revenue_calc.py
==========================
Validates financial calculation rules in `gold.gold_daily_revenue`:
Indonesian PPN tax regimes and non-negative revenue invariants.
"""

from __future__ import annotations

import json

from scripts.seed_multi_source import execute_clickhouse_sql


def test_ppn_tax_calculation_in_gold_daily_revenue():
    """
    Validates that rows subject to Indonesian VAT (`tax_treatment IN ('PPN_11', 'PPN_12', 'TK1')`)
    have `rev_exppn < rev_inppn` and that tax-exempt rows (`EXEMPT`) have `rev_exppn == rev_inppn`.
    """
    raw = execute_clickhouse_sql(
        """
        SELECT
            tax_treatment,
            rev_inppn,
            rev_exppn
        FROM gold.gold_daily_revenue
        WHERE rev_inppn > 1000
        LIMIT 25
        FORMAT JSONEachRow
        """
    )
    rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
    assert len(rows) > 0
    for r in rows:
        inppn = float(r["rev_inppn"])
        exppn = float(r["rev_exppn"])
        if r["tax_treatment"] in ("PPN_11", "PPN_12", "TK1"):
            assert exppn < inppn
        elif r["tax_treatment"] == "EXEMPT":
            assert exppn == inppn


def test_revenue_strictly_non_negative():
    """Asserts that `rev_inppn` and `rev_exppn` are strictly non-negative across all Gold rows."""
    neg_count = int(
        execute_clickhouse_sql(
            "SELECT countIf(rev_inppn < 0 OR rev_exppn < 0) FROM gold.gold_daily_revenue"
        )
    )
    total_count = int(execute_clickhouse_sql("SELECT count() FROM gold.gold_daily_revenue"))
    assert total_count > 0
    assert neg_count == 0

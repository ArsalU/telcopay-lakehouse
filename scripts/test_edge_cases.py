"""
scripts/test_edge_cases.py
==========================
TelcoPay Lakehouse - End-to-End Deterministic Edge-Case Verification CLI.

Verifies the 6-Level Waterfall pattern rules, deduplication, and Two-Stage Split-Horizon
Quarantine gates (Gate 1 & Gate 2) against ClickHouse `silver`, `gold`, and `quarantine` schemas.
"""

from __future__ import annotations

import subprocess
import sys

from scripts.seed_multi_source import execute_clickhouse_sql


def main() -> None:
    print("[1/2] Running deterministic edge-case pytest suite...")
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "tests/test_pattern_rules.py",
        "tests/test_deduplication.py",
        "tests/test_quarantine_gates.py",
        "tests/test_revenue_calc.py",
        "-v",
    ]
    res = subprocess.run(cmd, check=False)
    if res.returncode != 0:
        sys.exit(res.returncode)

    print("[2/2] Summarizing ClickHouse Quarantine & Gold metrics...")
    g1_cnt = int(execute_clickhouse_sql("SELECT count() FROM quarantine.input_failures"))
    g2_cnt = int(execute_clickhouse_sql("SELECT count() FROM quarantine.transformation_failures"))
    gold_cnt = int(execute_clickhouse_sql("SELECT count() FROM gold.fact_transactions"))
    print(f"  - Gate 1 (input_failures):          {g1_cnt}")
    print(f"  - Gate 2 (transformation_failures): {g2_cnt}")
    print(f"  - Gold Fact Transactions:           {gold_cnt}")
    print("\nALL ADVERSARIAL EDGE CASES PASSED WITH 100% CONFORMANCE.")


if __name__ == "__main__":
    main()

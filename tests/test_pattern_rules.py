"""
tests/test_pattern_rules.py
===========================
Validates 6-Level Waterfall pattern rules mapped through `pattern_rules.csv`
into `silver.int_transactions_enriched`.
"""

from __future__ import annotations

from scripts.seed_multi_source import execute_clickhouse_sql


def test_minimart_pattern_rule_modern_channel():
    """Verifies MiniMart Retail Mock maps to BUCKET_MODERN_CHANNEL."""
    res = execute_clickhouse_sql(
        """
        SELECT DISTINCT resolved_tier
        FROM silver.int_transactions_enriched
        WHERE positionCaseInsensitive(partner_name, 'MINIMART') > 0
        """
    )
    assert res == "BUCKET_MODERN_CHANNEL"


def test_switchnet_pattern_rule_switching_b2b():
    """Verifies SwitchNet B2B Gateway maps to BUCKET_SWITCHING_B2B."""
    res = execute_clickhouse_sql(
        """
        SELECT DISTINCT resolved_tier
        FROM silver.int_transactions_enriched
        WHERE positionCaseInsensitive(partner_name, 'SWITCHNET') > 0
        """
    )
    assert res == "BUCKET_SWITCHING_B2B"


def test_voucherhub_reseller_tier():
    """Verifies VoucherHub Kiosk resellers map to BUCKET_SERVER_TIER_1."""
    res = execute_clickhouse_sql(
        """
        SELECT DISTINCT resolved_tier
        FROM silver.int_transactions_enriched
        WHERE organization_code = 'VOUCHERHUB'
          AND positionCaseInsensitive(partner_name, 'VoucherKiosk') > 0
        """
    )
    assert "BUCKET_SERVER_TIER_1" in res.splitlines()

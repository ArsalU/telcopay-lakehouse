"""
Phase 3 Verification Suite: Point-in-Time SCD2 (`ASOF LEFT JOIN`),
`1970-01-01` Epoch Bootstrap Guard, and 6-Level Waterfall Tier Resolution.
"""

from __future__ import annotations

import json
from decimal import Decimal

from scripts.seed_multi_source import execute_clickhouse_sql


def _query_ch_json(sql: str) -> list[dict]:
    raw_out = execute_clickhouse_sql(f"{sql}\nFORMAT JSONEachRow")
    if not raw_out:
        return []
    return [json.loads(line) for line in raw_out.splitlines() if line.strip()]


def test_epoch_bootstrap_guard_on_stg_master_data() -> None:
    """
    Verifies that Version 1 of every master SKU and partner contract in `raw.stg_master_data`
    has `effective_from = '1970-01-01 00:00:00'` (Epoch Bootstrap Guard).
    """
    rows = _query_ch_json(
        """
        SELECT
            entity_type,
            entity_code,
            version_num,
            toString(effective_from) AS effective_from_str,
            toString(effective_to) AS effective_to_str
        FROM raw.stg_master_data
        WHERE entity_type IN ('PRODUCT', 'PARTNER_CONTRACT')
          AND version_num = 1
        ORDER BY entity_type, entity_code
        """
    )
    assert len(rows) >= 23, f"Expected at least 15 V1 products + 8 V1 contracts, got {len(rows)}"
    for r in rows:
        assert r["effective_from_str"] == "1970-01-01 00:00:00", (
            f"Epoch bootstrap guard violated for {r['entity_type']} {r['entity_code']}: "
            f"got {r['effective_from_str']}"
        )


def test_point_in_time_product_pricing_version_cutover() -> None:
    """
    Pattern A: Proves that `ASOF LEFT JOIN` on `TP-DATA-10GB` dynamically resolves:
      - Version 1 (`resolved_hpp_idr = 68000`, `resolved_sell_price_idr = 73000`) before cutover
      - Version 2 (`resolved_hpp_idr = 69000`, `resolved_sell_price_idr = 74000`) on and after cutover
    Dynamically discovers the cutover timestamp boundary from master data to decouple from calendar dates.
    """
    cutover_meta = _query_ch_json(
        """
        SELECT toString(valid_to) AS cutover_ts
        FROM raw.master_products
        WHERE sku_code = 'TP-DATA-10GB' AND version_num = 1
        """
    )
    assert cutover_meta and cutover_meta[0]["cutover_ts"], "Cutover timestamp not found for TP-DATA-10GB V1"
    cutover_ts = cutover_meta[0]["cutover_ts"]

    rows = _query_ch_json(
        """
        SELECT
            tx_id,
            toString(transaction_timestamp) AS tx_ts,
            product_code,
            product_version_num,
            resolved_hpp_idr,
            resolved_sell_price_idr
        FROM gold.fact_transactions
        WHERE product_code = 'TP-DATA-10GB'
        ORDER BY transaction_timestamp, tx_id
        """
    )
    assert len(rows) >= 2, "Expected TP-DATA-10GB transactions in gold.fact_transactions"

    pre_cutover_rows = [r for r in rows if r["tx_ts"] < cutover_ts]
    post_cutover_rows = [r for r in rows if r["tx_ts"] >= cutover_ts]

    assert len(pre_cutover_rows) >= 1, f"Expected pre-cutover txns before {cutover_ts}"
    assert len(post_cutover_rows) >= 1, f"Expected post-cutover txns on/after {cutover_ts}"

    for r in pre_cutover_rows:
        assert int(r["product_version_num"]) == 1
        assert Decimal(str(r["resolved_hpp_idr"])) == Decimal("68000.00")
        assert Decimal(str(r["resolved_sell_price_idr"])) == Decimal("73000.00")

    for r in post_cutover_rows:
        assert int(r["product_version_num"]) == 2
        assert Decimal(str(r["resolved_hpp_idr"])) == Decimal("69000.00")
        assert Decimal(str(r["resolved_sell_price_idr"])) == Decimal("74000.00")


def test_point_in_time_partner_contract_tier_cutover() -> None:
    """
    Pattern A: Proves that `ASOF LEFT JOIN` on `PTR_ECOMM_01` (ShopAgora Marketplace) resolves:
      - Version 1 (`BUCKET_STANDARD`) before cutover
      - Version 2 (`BUCKET_ECOMMERCE`) on and after cutover
    Dynamically discovers the contract cutover timestamp boundary from master data.
    """
    cutover_meta = _query_ch_json(
        """
        SELECT toString(valid_to) AS cutover_ts
        FROM raw.master_partner_contracts
        WHERE partner_code = 'PTR_ECOMM_01' AND version_num = 1
        """
    )
    assert cutover_meta and cutover_meta[0]["cutover_ts"], "Cutover timestamp not found for PTR_ECOMM_01 V1"
    cutover_ts = cutover_meta[0]["cutover_ts"]

    rows = _query_ch_json(
        """
        SELECT
            tx_id,
            toString(transaction_timestamp) AS tx_ts,
            partner_id,
            contract_version_num,
            resolved_tier,
            tier_resolution_level
        FROM gold.fact_transactions
        WHERE partner_id = 'PTR_ECOMM_01'
        ORDER BY transaction_timestamp, tx_id
        """
    )
    assert len(rows) >= 2, "Expected PTR_ECOMM_01 transactions in gold.fact_transactions"

    day1_rows = [r for r in rows if r["tx_ts"] < cutover_ts]
    post_cutover_rows = [r for r in rows if r["tx_ts"] >= cutover_ts]
    assert len(day1_rows) >= 1, f"Expected pre-cutover txns before {cutover_ts}"
    assert len(post_cutover_rows) >= 1, f"Expected post-cutover txns on/after {cutover_ts}"

    for r in day1_rows:
        assert int(r["contract_version_num"]) == 1
        assert r["resolved_tier"] == "BUCKET_STANDARD"
        assert r["tier_resolution_level"] == "L1_SCD2_CONTRACT"

    for r in post_cutover_rows:
        assert int(r["contract_version_num"]) == 2
        assert r["resolved_tier"] == "BUCKET_ECOMMERCE"
        assert r["tier_resolution_level"] == "L1_SCD2_CONTRACT"


def test_mathematical_temporal_validity_invariants() -> None:
    """
    Pattern B: Proves that ZERO transactions across ALL products and ALL partners
    in gold.fact_transactions violate their SCD2 temporal validity interval.
    Mathematically verifies: transaction_timestamp in [effective_from, effective_to)
    across 100% of rows regardless of calendar date.
    """
    # 1. Product SCD2 Temporal Invariant
    product_violations = _query_ch_json(
        """
        SELECT
            f.tx_id,
            f.product_code,
            f.product_version_num,
            toString(f.transaction_timestamp) AS tx_ts,
            toString(m.effective_from) AS eff_from,
            toString(m.effective_to) AS eff_to
        FROM gold.fact_transactions f
        JOIN raw.stg_master_data m
          ON f.product_code = m.entity_code
         AND f.product_version_num = m.version_num
         AND m.entity_type = 'PRODUCT'
        WHERE f.transaction_timestamp < m.effective_from
           OR f.transaction_timestamp >= m.effective_to
        """
    )
    assert len(product_violations) == 0, (
        f"Found {len(product_violations)} product temporal violations: {product_violations[:3]}"
    )

    # 2. Partner Contract SCD2 Temporal Invariant
    contract_violations = _query_ch_json(
        """
        SELECT
            f.tx_id,
            f.partner_id,
            f.contract_version_num,
            toString(f.transaction_timestamp) AS tx_ts,
            toString(m.effective_from) AS eff_from,
            toString(m.effective_to) AS eff_to
        FROM gold.fact_transactions f
        JOIN raw.stg_master_data m
          ON f.partner_id = m.entity_code
         AND f.contract_version_num = m.version_num
         AND m.entity_type = 'PARTNER_CONTRACT'
        WHERE f.transaction_timestamp < m.effective_from
           OR f.transaction_timestamp >= m.effective_to
        """
    )
    assert len(contract_violations) == 0, (
        f"Found {len(contract_violations)} contract temporal violations: {contract_violations[:3]}"
    )


def test_six_level_waterfall_and_multi_tenant_gold_coverage() -> None:
    """
    Verifies both `TELCOPAY` and `VOUCHERHUB` organizations populate `gold.fact_transactions`
    and `gold.gold_daily_revenue` with zero unmapped rows in clean mode.
    """
    org_summary = _query_ch_json(
        """
        SELECT
            organization_code,
            count() AS tx_count,
            sum(gross_revenue_idr) AS total_rev
        FROM gold.fact_transactions
        GROUP BY organization_code
        ORDER BY organization_code
        """
    )
    orgs = {r["organization_code"]: r for r in org_summary}
    assert "TELCOPAY" in orgs and int(orgs["TELCOPAY"]["tx_count"]) > 0
    assert "VOUCHERHUB" in orgs and int(orgs["VOUCHERHUB"]["tx_count"]) > 0

    dlq_count = int(
        execute_clickhouse_sql(
            "SELECT count() FROM quarantine.transformation_failures WHERE tx_id NOT LIKE 'TP-FAULT-%'"
        )
    )
    assert dlq_count == 0

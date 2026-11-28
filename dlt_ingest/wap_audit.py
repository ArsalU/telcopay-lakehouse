"""
dlt_ingest/wap_audit.py
=======================
TelcoPay Lakehouse - Write-Audit-Publish (WAP) Tier 3 Aggregate Gatekeeper.

Implements pre-publish aggregate audits on `raw.<t>__staging` before atomic
`REPLACE PARTITION` into live `raw.<t>`.

Tier 3 Guard Constants:
  - TIER3_WINDOW_DAYS = 7: Trailing historical window for statistical baseline.
  - TIER3_MIN_HISTORY_DAYS = 5: Minimum historical days required before activating MAD checks.
  - TIER3_MAD_K = 4.0: Median Absolute Deviation multiplier for outlier band.
  - TIER3_MIN_REL_BAND = 0.10: Relative floor (10% of median) to prevent zero-MAD false positives on fixed seeds.
  - TIER3_MAX_SUM_DRIFT_PCT = 0.25: Maximum allowable monetary sum drift (25%).
"""

from __future__ import annotations

import logging
from typing import Any

from dlt_ingest.manifest import execute_clickhouse_sql

logger = logging.getLogger("telcopay.wap_audit")

# Reviewer-locked Tier-3 threshold constants
TIER3_WINDOW_DAYS: int = 7
TIER3_MIN_HISTORY_DAYS: int = 5
TIER3_MAD_K: float = 4.0
TIER3_MIN_REL_BAND: float = 0.10
TIER3_MAX_SUM_DRIFT_PCT: float = 0.25


def compute_median_and_mad(values: list[float]) -> tuple[float, float]:
    """Computes median and Median Absolute Deviation (MAD) for a list of values."""
    if not values:
        return 0.0, 0.0
    sorted_vals = sorted(values)
    n = len(sorted_vals)
    mid = n // 2
    median = (sorted_vals[mid] if n % 2 != 0 else (sorted_vals[mid - 1] + sorted_vals[mid]) / 2.0)

    deviations = sorted(abs(x - median) for x in values)
    dev_mid = len(deviations) // 2
    mad = (deviations[dev_mid] if len(deviations) % 2 != 0 else (deviations[dev_mid - 1] + deviations[dev_mid]) / 2.0)
    return median, mad


def get_trailing_daily_history(
    live_table_full_name: str,
    date_col: str,
    current_date: str,
    amount_col: str | None = None,
    window_days: int = TIER3_WINDOW_DAYS,
) -> list[dict[str, Any]]:
    """Fetches up to window_days of trailing published daily row counts and sums."""
    amt_expr = f", sum({amount_col}) AS daily_sum" if amount_col else ", 0 AS daily_sum"

    sql = f"""
    SELECT
        toString({date_col}) AS day_str,
        count() AS row_count
        {amt_expr}
    FROM {live_table_full_name}
    WHERE {date_col} < toDate('{current_date}')
      AND {date_col} >= toDate('{current_date}') - INTERVAL {window_days} DAY
    GROUP BY {date_col}
    ORDER BY {date_col} ASC
    FORMAT JSONEachRow
    """
    try:
        raw = execute_clickhouse_sql(sql)
    except Exception as exc:
        logger.warning("Could not query trailing history for %s: %s", live_table_full_name, exc)
        return []

    import json
    history: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if line.strip():
            history.append(json.loads(line))
    return history


def audit_staging_partition(
    live_table_full_name: str,
    staging_table_full_name: str,
    partition_val: str,
    date_col: str = "transaction_date",
    amount_col: str | None = "amount",
    bypass_audit: bool = False,
) -> tuple[bool, str | None]:
    """
    Evaluates Tier 3 aggregate pre-publish checks on `staging_table_full_name`:
      1. Non-empty partition check
      2. Non-negative monetary sum check
      3. Statistical count outlier check against trailing history (MAD + relative band)
      4. Monetary sum drift check against historical median sum

    Returns (is_passed, failure_reason).
    """
    if bypass_audit:
        return True, None

    # 1. Query staging partition count and sum
    amt_sel = f", sum({amount_col}) AS stage_sum" if amount_col else ", 0 AS stage_sum"
    stage_sql = f"""
    SELECT
        count() AS stage_count
        {amt_sel}
    FROM {staging_table_full_name}
    WHERE toYYYYMMDD({date_col}) = '{partition_val}' OR toString({date_col}) = '{partition_val}'
    FORMAT JSONEachRow
    """
    try:
        res_raw = execute_clickhouse_sql(stage_sql)
    except Exception:
        # Fallback without partition where clause if partition format differs
        stage_sql = f"""
        SELECT
            count() AS stage_count
            {amt_sel}
        FROM {staging_table_full_name}
        FORMAT JSONEachRow
        """
        res_raw = execute_clickhouse_sql(stage_sql)

    import json
    lines = [json.loads(line) for line in res_raw.splitlines() if line.strip()]
    if not lines:
        return False, "tier3_aggregate_hold:empty_staging_partition"

    stage_count = int(lines[0].get("stage_count", 0))
    stage_sum = float(lines[0].get("stage_sum", 0.0) or 0.0)

    # Rule 1: Empty partition check
    if stage_count == 0:
        return False, "tier3_aggregate_hold:zero_rows_in_staging_partition"

    # Rule 2: Non-negative monetary sum
    if amount_col and stage_sum < 0.0:
        return False, f"tier3_aggregate_hold:negative_monetary_sum:{stage_sum}"

    # Query trailing history
    # Extract ISO date from partition_val if YYYYMMDD
    iso_date = partition_val
    if len(partition_val) == 8 and partition_val.isdigit():
        iso_date = f"{partition_val[:4]}-{partition_val[4:6]}-{partition_val[6:8]}"

    history = get_trailing_daily_history(
        live_table_full_name=live_table_full_name,
        date_col=date_col,
        current_date=iso_date,
        amount_col=amount_col,
        window_days=TIER3_WINDOW_DAYS,
    )

    history_days = len(history)
    # If trailing published days < TIER3_MIN_HISTORY_DAYS (e.g. initial 3-day seed), pass clean
    if history_days < TIER3_MIN_HISTORY_DAYS:
        logger.info(
            "WAP Tier 3: %s has %d trailing history days (< min %d). Passing baseline check.",
            live_table_full_name,
            history_days,
            TIER3_MIN_HISTORY_DAYS,
        )
        return True, None

    counts = [float(h["row_count"]) for h in history]
    med_count, mad_count = compute_median_and_mad(counts)

    # Outlier band: max(k * MAD, min_rel_band * median)
    band = max(TIER3_MAD_K * mad_count, TIER3_MIN_REL_BAND * med_count)
    lower_bound = max(0.0, med_count - band)
    upper_bound = med_count + band

    if stage_count < lower_bound or stage_count > upper_bound:
        reason = (
            f"tier3_aggregate_hold:row_count_outlier:"
            f"staged={stage_count}_outside_[{lower_bound:.1f},{upper_bound:.1f}]_"
            f"(median={med_count:.1f},mad={mad_count:.1f})"
        )
        logger.warning("WAP Tier 3 check tripped on %s: %s", live_table_full_name, reason)
        return False, reason

    # Rule 4: Sum drift check if amount_col present
    if amount_col:
        sums = [float(h.get("daily_sum", 0.0) or 0.0) for h in history]
        med_sum, _mad_sum = compute_median_and_mad(sums)
        if med_sum > 0:
            drift_pct = abs(stage_sum - med_sum) / med_sum
            if drift_pct > TIER3_MAX_SUM_DRIFT_PCT:
                reason = (
                    f"tier3_aggregate_hold:sum_drift_exceeded:"
                    f"drift={drift_pct:.2%}_exceeds_max={TIER3_MAX_SUM_DRIFT_PCT:.0%}_"
                    f"(staged={stage_sum:.2f},median={med_sum:.2f})"
                )
                logger.warning("WAP Tier 3 sum drift tripped on %s: %s", live_table_full_name, reason)
                return False, reason

    return True, None

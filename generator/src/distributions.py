"""
generator/src/distributions.py
===============================
Circadian volume distribution (Jakarta diurnal sine wave + weekend dip),
bounded Gaussian pricing perturbation ensuring margin integrity,
and multi-day operational stress profiles (7-day simulation matrix).
"""

import math
import random
from datetime import datetime

# 7-Day Operational Stress Matrix (~10 Million total transactions)
DAILY_PROFILES = {
    "2024-06-21": {"target_rows": 1_000_000, "profile": "baseline", "desc": "Normal Baseline (1M rows)"},
    "2024-06-22": {"target_rows": 750_000, "profile": "weekend", "desc": "Weekend Consumer Shift (750k rows)"},
    "2024-06-23": {
        "target_rows": 1_000_000,
        "profile": "dedup_storm",
        "desc": "Network Storm (1M rows, 15% duplicates)",
    },
    "2024-06-24": {"target_rows": 4_000_000, "profile": "payday_bump", "desc": "Payday Shockwave (4M rows 4x bump)"},
    "2024-06-25": {
        "target_rows": 1_000_000,
        "profile": "pattern_chaos",
        "desc": "Regex & Pattern Chaos (1M rows, 25% non-standard)",
    },
    "2024-06-26": {
        "target_rows": 1_000_000,
        "profile": "invalid_field_spike",
        "desc": "Invalid Field Spike (1M rows, 7% invalid org)",
    },
    "2024-06-27": {
        "target_rows": 1_000_000,
        "profile": "late_arrivals",
        "desc": "Late-Arriving Backfill (1M rows + backdated)",
    },
}


def compute_batch_size(current_dt: datetime, scale: float = 1.0) -> int:
    """
    Computes micro-batch row count for daemon mode based on WIB hour-of-day and day-of-week.
    Floor: 50 rows (night 01:00 - 05:00 WIB).
    Peak: 2,500 rows (afternoon 11:00 - 15:00 WIB).
    Weekend attenuation: 0.65x multiplier.
    """
    hour = current_dt.hour
    sine_factor = max(0.0, math.sin((hour - 5) / 19.0 * math.pi))

    # B2B weekend dip factor
    is_weekend = current_dt.weekday() >= 5
    weekend_factor = 0.65 if is_weekend else 1.0

    raw_batch = (50 + 2450 * (sine_factor**1.5)) * weekend_factor * scale

    # Stochastic micro-jitter +/- 5%
    jitter = random.uniform(0.95, 1.05)
    batch_size = int(raw_batch * jitter)
    return max(10, batch_size)


def perturb_prices(
    base_amount: float, base_hpp: float, base_customer_price: float, base_mitra_fee: float
) -> tuple[float, float, float, float]:
    """
    Applies bounded normal distribution noise delta ~ Normal(0, 0.03) clipped to [-0.08, 0.08].
    Uniformly perturbs the pricing triplet to preserve percentage profit margins (customer_price >= hpp),
    rounded to Indonesian Rupiah 100-step denominations.
    """
    delta = random.gauss(0.0, 0.03)
    delta = max(-0.08, min(0.08, delta))

    amount = round(max(100.0, base_amount * (1.0 + delta)) / 100.0) * 100.0
    customer_price = round(max(100.0, base_customer_price * (1.0 + delta)) / 100.0) * 100.0
    hpp = round(max(100.0, base_hpp * (1.0 + delta)) / 100.0) * 100.0
    mitra_fee = round(max(0.0, base_mitra_fee * (1.0 + delta)) / 100.0) * 100.0

    return amount, hpp, customer_price, mitra_fee

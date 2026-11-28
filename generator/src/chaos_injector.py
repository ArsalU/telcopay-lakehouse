"""
generator/src/chaos_injector.py
===============================
Controlled anomaly and chaos injection for TelcoPay Lakehouse stream generator.
"""

from __future__ import annotations

import random

import numpy as np

PATTERN_TEST_STRINGS = [
    "SwitchNet B2B Gateway",
    "MiniMart Retail Mock",
    "TelcoPay Regional West",
    "UNMAPPED_PARTNER_99",
]

FAILURE_CODES = ["05", "99", "TO"]


class ChaosInjector:
    def __init__(self, failure_rate: float = 0.015, anomaly_rate: float = 0.005):
        self.failure_rate = failure_rate
        self.anomaly_rate = anomaly_rate

    def inject_chaos(self, row: dict) -> dict:
        if random.random() < self.failure_rate:
            code = random.choice(FAILURE_CODES)
            row["status"] = "FAILED"
            row["status_code"] = code
            row["rc"] = code
            row["rc_desc"] = "Simulated System Fault"
            row["source_sheet_status"] = "FAILED"
        elif random.random() < self.anomaly_rate:
            row["nama_mitra"] = random.choice(PATTERN_TEST_STRINGS)
        return row

    def inject_anomalies(self, df_dict: dict) -> dict:
        total_rows = len(df_dict["transaction_id"])
        if total_rows == 0:
            return df_dict

        fail_mask = np.random.rand(total_rows) < self.failure_rate
        for i in np.where(fail_mask)[0]:
            df_dict["status"][i] = "FAILED"
            df_dict["status_code"][i] = random.choice(FAILURE_CODES)
            df_dict["rc"][i] = df_dict["status_code"][i]
            df_dict["rc_desc"][i] = "Simulated System Fault"

        anomaly_mask = np.random.rand(total_rows) < self.anomaly_rate
        for i in np.where(anomaly_mask)[0]:
            df_dict["nama_mitra"][i] = random.choice(PATTERN_TEST_STRINGS)

        return df_dict

    def inject_vectorized_chaos(self, profile: str, n: int, cols: dict, partition_date: str) -> None:
        if profile == "invalid_field_spike":
            spike_mask = np.random.rand(n) < 0.07
            cols["organization_code"][spike_mask] = ""
        elif profile == "pattern_chaos":
            pat_mask = np.random.rand(n) < 0.25
            cols["nama_mitra"][pat_mask] = "SwitchNet B2B Gateway"

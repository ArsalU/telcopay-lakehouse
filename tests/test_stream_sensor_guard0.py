"""
tests/test_stream_sensor_guard0.py
===================================
Unit Test Suite for Guard 0 Pre-Sensor Defensive Filtering in `telcopay_orchestration`.
"""

from __future__ import annotations

import unittest
from datetime import date, datetime
from unittest.mock import MagicMock, patch

from telcopay_orchestration.sensors.stream_sensor import (
    is_partition_in_flight,
    stream_landing_sensor,
    validate_guard0_file,
)


class TestValidateGuard0File(unittest.TestCase):
    """Tests the pure-function Guard 0 firewall rules."""

    def test_valid_historical_pattern(self):
        is_valid, part_date, reason = validate_guard0_file("stream_20240601_historical.parquet")
        self.assertTrue(is_valid)
        self.assertEqual(part_date, "2024-06-01")
        self.assertIsNone(reason)

    def test_valid_live_micro_batch(self):
        is_valid, part_date, reason = validate_guard0_file("stream_20240621_20260914_153917_c7ca56a0.parquet")
        self.assertTrue(is_valid)
        self.assertEqual(part_date, "2024-06-21")
        self.assertIsNone(reason)

    def test_valid_live_micro_batch_with_suffix(self):
        is_valid, part_date, reason = validate_guard0_file("stream_20240621_20260914_153917_burst_c7ca56a0.parquet")
        self.assertTrue(is_valid)
        self.assertEqual(part_date, "2024-06-21")
        self.assertIsNone(reason)

    def test_invalid_extension_csv(self):
        is_valid, part_date, reason = validate_guard0_file("test_sample.csv")
        self.assertFalse(is_valid)
        self.assertIsNone(part_date)
        self.assertEqual(reason, "INVALID_EXTENSION")

    def test_malformed_name_corrupt_date(self):
        is_valid, part_date, reason = validate_guard0_file("stream_corrupt_date.parquet")
        self.assertFalse(is_valid)
        self.assertIsNone(part_date)
        self.assertEqual(reason, "MALFORMED_NAME_PATTERN")

    def test_invalid_calendar_feb_30(self):
        is_valid, part_date, reason = validate_guard0_file("stream_20240230_historical.parquet")
        self.assertFalse(is_valid)
        self.assertIsNone(part_date)
        self.assertEqual(reason, "INVALID_CALENDAR_DATE")

    def test_out_of_bounds_epoch_default(self):
        is_valid, part_date, reason = validate_guard0_file("stream_19700101_historical.parquet")
        self.assertFalse(is_valid)
        self.assertIsNone(part_date)
        self.assertIn("OUT_OF_BOUNDS_DATE", reason or "")

    def test_custom_bounds_override(self):
        custom_min = date(2024, 6, 10)
        custom_max = date(2024, 6, 20)
        is_valid, _, reason = validate_guard0_file(
            "stream_20240605_historical.parquet", min_date=custom_min, max_date=custom_max
        )
        self.assertFalse(is_valid)
        self.assertIn("OUT_OF_BOUNDS_DATE", reason or "")

        is_valid, part_date, _ = validate_guard0_file(
            "stream_20240615_historical.parquet", min_date=custom_min, max_date=custom_max
        )
        self.assertTrue(is_valid)
        self.assertEqual(part_date, "2024-06-15")


class TestInFlightRunProtection(unittest.TestCase):
    """Tests the in-flight run collision guard."""

    def test_no_instance_returns_false(self):
        context = MagicMock()
        context.instance = None
        self.assertFalse(is_partition_in_flight(context, "2026-06-01"))

    def test_active_run_detected(self):
        context = MagicMock()
        mock_run = MagicMock()
        mock_run.run_id = "run-active-123"
        context.instance.get_runs.return_value = [mock_run]

        self.assertTrue(is_partition_in_flight(context, "2026-06-01"))
        context.instance.get_runs.assert_called_once()


class TestStreamLandingSensorGuard0(unittest.TestCase):
    """Tests end-to-end sensor evaluation, filtering, coalescing, and cursor management."""

    def _make_file_info(self, path: str, mtime_ts: float):
        import pyarrow.fs as pafs

        info = MagicMock()
        info.type = pafs.FileType.File
        info.path = path
        info.mtime = datetime.fromtimestamp(mtime_ts)
        return info

    def test_sensor_rejects_invalid_files_and_emits_valid(self):
        mock_fs = MagicMock()
        base_ts = 1718928000.0
        files = [
            self._make_file_info("telcopay-data-lake-raw/bronze/core_transactions/test_sample.csv", base_ts + 10.0),
            self._make_file_info(
                "telcopay-data-lake-raw/bronze/core_transactions/stream_corrupt_date.parquet", base_ts + 20.0
            ),
            self._make_file_info(
                "telcopay-data-lake-raw/bronze/core_transactions/stream_19700101_historical.parquet", base_ts + 30.0
            ),
            self._make_file_info(
                "telcopay-data-lake-raw/bronze/core_transactions/stream_20240621_20260914_153917_c7ca56a0.parquet",
                base_ts + 40.0,
            ),
            self._make_file_info(
                "telcopay-data-lake-raw/bronze/core_transactions/stream_20240621_20260914_154218_ee30af50.parquet",
                base_ts + 50.0,
            ),
        ]
        mock_fs.get_file_info.return_value = files

        context = MagicMock()
        context.cursor = str(base_ts)
        context.instance = None

        with (
            patch("pyarrow.fs.GcsFileSystem", return_value=mock_fs),
            patch.dict("os.environ", {"STORAGE_BACKEND": "gcs"}),
        ):
            result = stream_landing_sensor._raw_fn(context)

        self.assertEqual(len(result.run_requests), 1)
        req = result.run_requests[0]
        self.assertEqual(req.partition_key, "2024-06-21")
        self.assertEqual(req.tags["execution_date"], "2024-06-21")
        self.assertEqual(req.tags["coalesced_file_count"], "2")
        self.assertEqual(float(result.cursor), base_ts + 50.0)

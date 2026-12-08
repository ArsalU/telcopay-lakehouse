"""
tests/test_nrt_resilience_and_runway.py
======================================
Unit & contract verification suite for the 3 lean NRT Speed Layer upgrades:
  1. Short NRT HTTP timeouts (10s) vs. batch default (600s) + debounced CRITICAL outage paging.
  2. Bounded in-memory FIFO retry buffer (`BoundedODSRetryBuffer`) recovering from short ClickHouse blips.
  3. Zero-scan PostgreSQL balance snapshot migration (`007`), lightweight sync, and per-partner deposit
     decay & runway views in ClickHouse Hot ODS.
"""

from __future__ import annotations

import datetime
import pathlib
import sys
from decimal import Decimal
from unittest.mock import MagicMock, patch

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


class _FakeMappingsResult:
    def __init__(self, rows: list[dict]):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return self._rows


class _FakeConn:
    def __init__(self, responses: list[object]):
        self.executed_sql: list[str] = []
        self._responses = list(responses)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.executed_sql.append(sql)
        nxt = self._responses.pop(0)
        if isinstance(nxt, list):
            return _FakeMappingsResult(nxt)
        res = MagicMock()
        res.scalar.return_value = nxt
        return res


class _FakeEngine:
    def __init__(self, conn: _FakeConn):
        self.conn = conn

    def connect(self):
        return self.conn


def test_nrt_vs_batch_clickhouse_http_timeouts():
    from scripts.seed_multi_source import execute_clickhouse_sql, insert_clickhouse_json_rows
    from telcopay_orchestration.ops.ods_promoter import stream_micro_batch_to_ods

    observed_timeouts: list[float] = []

    class _Resp:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b""

    def _fake_urlopen(req, timeout=None):
        observed_timeouts.append(float(timeout))
        return _Resp()

    with patch("urllib.request.urlopen", side_effect=_fake_urlopen):
        execute_clickhouse_sql("SELECT 1")
        insert_clickhouse_json_rows("ods.rt_events_hot", [{"tx_id": "T1"}], async_insert=True)
        stream_micro_batch_to_ods([{"tx_id": "T2", "amount": "10000.00"}], verify_counts=False)
        stream_micro_batch_to_ods([{"tx_id": "T3", "amount": "10000.00"}], verify_counts=False, timeout=7.5)

    assert observed_timeouts == [600.0, 600.0, 10.0, 7.5]


def test_nrt_health_tracker_absorbs_blips_escalates_and_recovers():
    from scripts.stream_ods_worker import NRTStreamHealthTracker

    clock_now = [1000.0]
    alerts: list[dict] = []
    recoveries: list[dict] = []

    def _clock() -> float:
        return clock_now[0]

    tracker = NRTStreamHealthTracker(
        failure_threshold=4,
        max_lag_seconds=60.0,
        alert_cooldown_seconds=300.0,
        clock=_clock,
    )

    with (
        patch("scripts.stream_ods_worker.send_alert_card", side_effect=lambda **kw: alerts.append(kw) or True),
        patch("scripts.stream_ods_worker.send_activity_card", side_effect=lambda **kw: recoveries.append(kw) or True),
    ):
        # 1-2 isolated ticks are absorbed silently without paging
        clock_now[0] = 1015.0
        assert tracker.record_failure("transient timeout", {"pending_batches": 1, "dropped_rows": 0}, "2026-12-08") is False
        clock_now[0] = 1030.0
        assert tracker.record_failure("transient timeout", {"pending_batches": 2, "dropped_rows": 0}, "2026-12-08") is False
        assert alerts == []

        # Recovery from brief blip sends no recovery notice because no CRITICAL page was sent
        clock_now[0] = 1045.0
        assert tracker.record_success(replayed_rows=348, partition_date="2026-12-08") is False
        assert recoveries == []

        # Sustained outage hits failure_threshold=4 and pages CRITICAL once within cooldown
        for step in range(3):
            clock_now[0] += 10.0
            assert tracker.record_failure("connection refused", {"pending_batches": step + 1, "dropped_rows": 0}, "2026-12-08") is False
        clock_now[0] += 10.0
        assert tracker.record_failure("connection refused", {"pending_batches": 4, "dropped_rows": 0}, "2026-12-08") is True
        assert len(alerts) == 1
        assert alerts[0]["severity"] == "CRITICAL"

        # Within cooldown window, additional failures do not spam alerts
        clock_now[0] += 30.0
        assert tracker.record_failure("connection refused", {"pending_batches": 5, "dropped_rows": 0}, "2026-12-08") is False
        assert len(alerts) == 1

        # Recovery after CRITICAL alert emits activity card
        clock_now[0] += 15.0
        assert tracker.record_success(replayed_rows=696, partition_date="2026-12-08") is True
        assert len(recoveries) == 1
        assert "Recovered" in recoveries[0]["title"]

        # Freshness lag threshold alone triggers alert on long gaps
        clock_now[0] += 70.0
        assert tracker.record_failure("slow socket stall", {"pending_batches": 1, "dropped_rows": 0}, "2026-12-08") is True
        assert len(alerts) == 2


def test_bounded_retry_buffer_fifo_eviction_and_drain():
    from scripts.stream_ods_worker import BoundedODSRetryBuffer

    buf = BoundedODSRetryBuffer(max_batches=3, max_drain_per_tick=2)
    buf.enqueue([{"tx_id": "B1"}])
    buf.enqueue([{"tx_id": "B2"}])
    buf.enqueue([{"tx_id": "B3"}])
    # Adding B4 evicts B1 cleanly without growing unbounded
    dropped = buf.enqueue([{"tx_id": "B4"}])
    assert dropped == 1
    assert buf.dropped_batches == 1
    assert buf.dropped_rows == 1
    assert buf.pending_batches == 3
    assert buf.pending_rows == 3

    pushed: list[str] = []

    def _flaky_push(batch: list[dict]) -> None:
        tid = batch[0]["tx_id"]
        if tid == "B3":
            raise RuntimeError("transient CH overload")
        pushed.append(tid)

    # First drain succeeds for B2, fails on B3 and preserves B3 ahead of B4
    try:
        buf.drain(_flaky_push)
        raise AssertionError("Expected drain to raise on B3")
    except RuntimeError:
        pass
    assert pushed == ["B2"]
    assert buf.pending_batches == 2

    res = buf.drain(lambda b: pushed.append(b[0]["tx_id"]))
    assert res["replayed_batches"] == 2
    assert pushed == ["B2", "B3", "B4"]
    assert buf.pending_batches == 0
    assert buf.replayed_batches == 3


def test_run_stream_worker_continuous_recovers_blips_and_syncs_balances():
    import scripts.stream_ods_worker as worker

    tick_counter = {"n": 0}
    pushed_batches: list[tuple[list[str], float]] = []
    balance_sync_calls: list[float] = []

    def _fake_stream_real_clock_batch(**kwargs):
        assert kwargs.get("sync_ods") is False
        assert kwargs.get("return_ods_rows") is True
        tick_counter["n"] += 1
        idx = tick_counter["n"]
        return {
            "status": "OK",
            "local_date": "2026-12-08",
            "day_index": 1,
            "generated_rows": 2,
            "ods_landed_rows": 0,
            "ods_rows": [
                {"tx_id": f"TX-{idx}-A", "partner_id": "PTR_ECOMM_01"},
                {"tx_id": f"TX-{idx}-B", "partner_id": "PTR_WALLET_02"},
            ],
        }

    def _fake_stream_ods(rows, verify_counts=False, timeout=10.0):
        tx_ids = [r["tx_id"] for r in rows]
        # Fail tick 1 and tick 2 pushes so they queue; recover on tick 3
        if tick_counter["n"] in (1, 2):
            raise TimeoutError("clickhouse blip")
        pushed_batches.append((tx_ids, timeout))
        if tick_counter["n"] == 3 and len(pushed_batches) == 3:
            worker._STOP_REQUESTED = True
        return {"landed_rows": len(rows), "live_valid_rows": len(rows), "hot_dlq_rows": 0}

    def _fake_sync_balances(timeout=10.0):
        balance_sync_calls.append(timeout)
        return {"synced_rows": 4, "partner_rows": 2, "biller_rows": 2}

    with (
        patch.object(worker, "bootstrap_hot_ods_schema"),
        patch.object(worker, "check_active_parts_health", return_value={"total_active_parts": 4, "status": "HEALTHY", "max_threshold": 300}),
        patch.object(worker, "stream_micro_batch_to_ods", side_effect=_fake_stream_ods),
        patch.object(worker, "sync_live_deposit_balances_to_ods", side_effect=_fake_sync_balances),
        patch("scripts.showcase_engine.load_showcase_config", return_value=object()),
        patch("scripts.showcase_engine.stream_real_clock_batch", side_effect=_fake_stream_real_clock_batch),
        patch.object(worker.time, "sleep", return_value=None),
    ):
        worker.run_stream_worker(
            duration=10.0,
            interval=0.0,
            batch_size=2,
            continuous=True,
            mode="full",
            ods_timeout=9.0,
            retry_buffer_max_batches=10,
            alert_failure_threshold=5,
            balance_sync_interval=0.1,
        )

    assert tick_counter["n"] == 3
    assert [batch[0] for batch in pushed_batches] == [
        ["TX-1-A", "TX-1-B"],
        ["TX-2-A", "TX-2-B"],
        ["TX-3-A", "TX-3-B"],
    ]
    assert all(t == 9.0 for _, t in pushed_batches)
    assert balance_sync_calls == [9.0]


def test_migration_007_and_zero_scan_balance_sync():
    migration_sql = (REPO_ROOT / "ledger" / "migrations" / "007_partner_balances_snapshot.sql").read_text(
        encoding="utf-8"
    )
    assert "CREATE TABLE IF NOT EXISTS public.partner_balances" in migration_sql
    assert "AFTER INSERT ON public.postings" in migration_sql
    assert "FOR EACH STATEMENT" in migration_sql
    assert "np.account_code IN ('2110', '2115')" in migration_sql
    assert "ORDER BY je.organization_code, je.partner_code" in migration_sql

    from telcopay_orchestration.ops.ods_promoter import (
        fetch_live_deposit_balances_from_pg,
        sync_live_deposit_balances_to_ods,
    )

    now_utc = datetime.datetime(2026, 12, 8, 14, 0, 0, tzinfo=datetime.UTC)
    fake_conn = _FakeConn(
        responses=[
            [
                {"account_code": "1130", "net_balance": Decimal("40000000.00"), "version": 12, "updated_at": now_utc},
                {"account_code": "1131", "net_balance": Decimal("15000000.00"), "version": 5, "updated_at": now_utc},
            ],
            True,
            [
                {
                    "organization_code": "TELCOPAY",
                    "partner_code": "PTR_ECOMM_01",
                    "net_balance": Decimal("95000000.50"),
                    "version": 42,
                    "updated_at": now_utc,
                }
            ],
        ]
    )
    fake_engine = _FakeEngine(fake_conn)

    with patch("telcopay_orchestration.ops.ods_promoter.get_engine", return_value=fake_engine):
        rows = fetch_live_deposit_balances_from_pg()

    # Strictly O(1)/small-table reads: never scans postings or journal_entries
    joined_sql = "\n".join(fake_conn.executed_sql).lower()
    assert "postings" not in joined_sql
    assert "journal_entries" not in joined_sql
    assert len(rows) == 3
    assert rows[0]["entity_type"] == "BILLER"
    assert rows[0]["entity_code"] == "BILLER_CORETELCO"
    assert rows[2]["entity_type"] == "PARTNER"
    assert rows[2]["entity_code"] == "PTR_ECOMM_01"
    assert rows[2]["account_code"] == "2110"
    assert rows[2]["remaining_balance_idr"] == "95000000.50"

    fake_conn_sync = _FakeConn(
        responses=[
            [{"account_code": "1130", "net_balance": Decimal("1000.00"), "version": 1, "updated_at": now_utc}],
            True,
            [],
        ]
    )
    with (
        patch("telcopay_orchestration.ops.ods_promoter.get_engine", return_value=_FakeEngine(fake_conn_sync)),
        patch("telcopay_orchestration.ops.ods_promoter.insert_clickhouse_json_rows") as mock_insert,
    ):
        sync_res = sync_live_deposit_balances_to_ods(timeout=8.5)

    assert sync_res == {"synced_rows": 1, "partner_rows": 0, "biller_rows": 1}
    mock_insert.assert_called_once()
    assert mock_insert.call_args.args[0] == "ods.live_balance_snapshots"
    assert mock_insert.call_args.kwargs["async_insert"] is True
    assert mock_insert.call_args.kwargs["timeout"] == 8.5


def test_bootstrap_hot_ods_adds_per_partner_burn_and_runway_preserving_legacy_pulse():
    from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema

    executed_ddls: list[str] = []

    def _fake_exec(sql: str, database: str = "default", timeout: float = 600.0) -> str:
        executed_ddls.append(sql)
        if "FROM system.tables" in sql:
            return "1"
        return ""

    with patch("scripts.bootstrap_hot_ods.execute_clickhouse_sql", side_effect=_fake_exec):
        bootstrap_hot_ods_schema()

    full_sql = "\n".join(executed_ddls)
    assert "CREATE TABLE IF NOT EXISTS ods.live_minute_pulse" in full_sql
    assert "CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_minute_pulse" in full_sql
    assert "CREATE TABLE IF NOT EXISTS ods.live_partner_burn_pulse" in full_sql
    assert "CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_partner_burn_pulse" in full_sql
    assert "ORDER BY (pulse_minute, organization_code, partner_id, biller_code)" in full_sql
    assert "CREATE TABLE IF NOT EXISTS ods.live_balance_snapshots" in full_sql
    assert "ReplacingMergeTree(_synced_at)" in full_sql
    assert "CREATE OR REPLACE VIEW ods.vw_partner_deposit_runway AS" in full_sql
    assert "estimated_runway_minutes" in full_sql
    assert "CRITICAL_LOW" in full_sql
    assert "WARNING_WIRE_NOW" in full_sql

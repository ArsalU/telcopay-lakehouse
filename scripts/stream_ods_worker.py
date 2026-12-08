"""
scripts/stream_ods_worker.py
============================
TelcoPay Lakehouse - Controllable Near Real-Time ODS Stream Worker.

Continuously streams deterministic micro-batches into `ods.rt_events_hot`
at configurable tick intervals (--interval) for a total duration (--duration),
measuring sub-2s Materialized View enrichment into `ods.live_transactions`,
`ods.live_quarantine_dlq`, and `ods.live_minute_pulse`.
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import datetime
import logging
import os
import pathlib
import signal
import sys
import time
from collections.abc import Callable
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
from telcopay_orchestration.notifications.discord import send_activity_card, send_alert_card
from telcopay_orchestration.ops.ods_promoter import (
    check_active_parts_health,
    stream_micro_batch_to_ods,
    sync_live_deposit_balances_to_ods,
)

logger = logging.getLogger("telcopay.stream_worker")
_STOP_REQUESTED = False


class BoundedODSRetryBuffer:
    """
    Fixed-capacity FIFO in-memory buffer for failed NRT Hot ODS micro-batches.

    Keeps memory strictly bounded on constrained hosts (e.g. 230M container on 4 GB RAM)
    while automatically absorbing transient 15-60s ClickHouse blips without Postgres IOPS churn.
    """

    def __init__(self, max_batches: int = 20, max_drain_per_tick: int = 4) -> None:
        self.max_batches = max(1, int(max_batches))
        self.max_drain_per_tick = max(1, int(max_drain_per_tick))
        self._queue: collections.deque[list[dict[str, Any]]] = collections.deque()
        self._pending_rows = 0
        self._replayed_batches = 0
        self._replayed_rows = 0
        self._dropped_batches = 0
        self._dropped_rows = 0

    @property
    def pending_batches(self) -> int:
        return len(self._queue)

    @property
    def pending_rows(self) -> int:
        return self._pending_rows

    @property
    def replayed_batches(self) -> int:
        return self._replayed_batches

    @property
    def replayed_rows(self) -> int:
        return self._replayed_rows

    @property
    def dropped_batches(self) -> int:
        return self._dropped_batches

    @property
    def dropped_rows(self) -> int:
        return self._dropped_rows

    def enqueue(self, batch: list[dict[str, Any]]) -> int:
        """Append a failed batch to the buffer, evicting the oldest if at capacity. Returns dropped rows."""
        if not batch:
            return 0
        dropped_now = 0
        while len(self._queue) >= self.max_batches:
            evicted = self._queue.popleft()
            evicted_len = len(evicted)
            self._pending_rows = max(0, self._pending_rows - evicted_len)
            self._dropped_batches += 1
            self._dropped_rows += evicted_len
            dropped_now += evicted_len
            logger.warning(
                "NRT retry buffer full (%d batches); evicted oldest batch of %d rows (reconciled at EOD).",
                self.max_batches,
                evicted_len,
            )
        copied = list(batch)
        self._queue.append(copied)
        self._pending_rows += len(copied)
        return dropped_now

    def drain(self, push_fn: Callable[[list[dict[str, Any]]], Any]) -> dict[str, int]:
        """Replay up to `max_drain_per_tick` buffered batches in FIFO order."""
        replayed_batches_now = 0
        replayed_rows_now = 0
        while self._queue and replayed_batches_now < self.max_drain_per_tick:
            batch = self._queue.popleft()
            try:
                push_fn(batch)
            except Exception:
                self._queue.appendleft(batch)
                raise
            batch_len = len(batch)
            self._pending_rows = max(0, self._pending_rows - batch_len)
            self._replayed_batches += 1
            self._replayed_rows += batch_len
            replayed_batches_now += 1
            replayed_rows_now += batch_len
        return {
            "replayed_batches": replayed_batches_now,
            "replayed_rows": replayed_rows_now,
            "remaining_batches": len(self._queue),
        }

    def stats(self) -> dict[str, int]:
        return {
            "pending_batches": self.pending_batches,
            "pending_rows": self.pending_rows,
            "replayed_batches": self._replayed_batches,
            "replayed_rows": self._replayed_rows,
            "dropped_batches": self._dropped_batches,
            "dropped_rows": self._dropped_rows,
        }


class NRTStreamHealthTracker:
    """
    Tracks consecutive NRT tick failures and freshness lag to escalate prolonged outages
    mid-day via Discord alerts while quietly absorbing isolated 1-2 tick blips.
    """

    def __init__(
        self,
        failure_threshold: int = 8,
        max_lag_seconds: float = 180.0,
        alert_cooldown_seconds: float = 900.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.max_lag_seconds = max(1.0, float(max_lag_seconds))
        self.alert_cooldown_seconds = max(1.0, float(alert_cooldown_seconds))
        self.clock = clock
        now = float(self.clock())
        self.consecutive_failures = 0
        self.last_success_mono = now
        self.outage_started_mono: float | None = None
        self.alert_active = False
        self.last_alert_mono: float | None = None

    def record_failure(
        self,
        error_msg: str,
        buffer_stats: dict[str, int] | None = None,
        partition_date: str | None = None,
    ) -> bool:
        """Record a stream failure and fire a debounced CRITICAL alert if outage thresholds are breached."""
        now = float(self.clock())
        self.consecutive_failures += 1
        if self.outage_started_mono is None:
            self.outage_started_mono = now
        lag_seconds = max(0.0, now - self.last_success_mono)

        threshold_breached = (
            self.consecutive_failures >= self.failure_threshold
            or lag_seconds >= self.max_lag_seconds
        )
        if not threshold_breached:
            return False

        if self.last_alert_mono is not None and (now - self.last_alert_mono) < self.alert_cooldown_seconds:
            return False

        stats = buffer_stats or {}
        truncated_err = (error_msg or "Unknown NRT stream error")[:500]
        send_alert_card(
            title="NRT Hot ODS Stream Outage / Freshness Lag",
            description=(
                "The near-real-time ClickHouse Hot ODS stream exceeded the mid-day outage threshold. "
                "PostgreSQL commits remain durable and EOD reconciliation will close any gap."
            ),
            fields=[
                {"name": "Consecutive Failures", "value": f"`{self.consecutive_failures}`", "inline": True},
                {"name": "Freshness Lag", "value": f"`{lag_seconds:.0f}s`", "inline": True},
                {
                    "name": "Buffered / Dropped",
                    "value": f"`{stats.get('pending_batches', 0)}b / {stats.get('dropped_rows', 0)}r`",
                    "inline": True,
                },
                {"name": "Last Error", "value": f"```\n{truncated_err}\n```", "inline": False},
            ],
            severity="CRITICAL",
            partition_date=partition_date,
        )
        self.alert_active = True
        self.last_alert_mono = now
        return True

    def record_success(self, replayed_rows: int = 0, partition_date: str | None = None) -> bool:
        """Reset failure streaks and emit a recovery notification if a CRITICAL outage alert was active."""
        now = float(self.clock())
        was_alert_active = self.alert_active
        outage_seconds = max(0.0, now - self.outage_started_mono) if self.outage_started_mono is not None else 0.0

        self.consecutive_failures = 0
        self.last_success_mono = now
        self.outage_started_mono = None
        if was_alert_active:
            self.alert_active = False
            self.last_alert_mono = None
            send_activity_card(
                title="NRT Hot ODS Stream Recovered",
                description="ClickHouse Hot ODS streaming recovered and resumed healthy micro-batch ingestion.",
                fields=[
                    {"name": "Outage Duration", "value": f"`{outage_seconds:.0f}s`", "inline": True},
                    {"name": "Replayed Buffered Rows", "value": f"`{replayed_rows:,}`", "inline": True},
                ],
                partition_date=partition_date,
            )
            return True
        return False


def _handle_stop_signal(signum: int, _frame: Any) -> None:
    global _STOP_REQUESTED
    logger.info("Received signal %s; shutting down stream worker cleanly after current tick.", signum)
    _STOP_REQUESTED = True


def generate_micro_batch(
    batch_idx: int,
    batch_size: int,
    settlement_date: str,
) -> list[dict[str, Any]]:
    now_ts = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    batch: list[dict[str, Any]] = []

    for i in range(1, batch_size + 1):
        tx_id = f"TP-STREAM-{batch_idx:04d}-{i:04d}"
        batch.append(
            {
                "tx_id": tx_id,
                "transaction_id": tx_id,
                "reference_number": f"REF-STR-{batch_idx:04d}-{i:04d}",
                "transaction_timestamp": now_ts,
                "transaction_date": settlement_date,
                "organization_code": "TELCOPAY",
                "partner_id": "PTR_ECOMM_01",
                "partner_name": "ShopAgora Marketplace",
                "customer_id": "CUST-PTR_ECOMM_01",
                "customer_name": "ShopAgora Marketplace",
                "biller_code": "BILLER_CORETELCO",
                "msisdn": f"62811{batch_idx:03d}{i:04d}"[:13],
                "product_code": "TP-PULSA-10K",
                "product_name": "CoreTelco Airtime 10K",
                "product_category": "PULSA",
                "amount": 10500.00,
                "customer_price": 10000.00,
                "hpp": 9800.00,
                "wholesale_cost_hpp": 9800.00,
                "mitra_fee": 105.00,
                "status_code": "00",
                "status": "SUCCESS",
                "source_sheet_status": "SUCCESS",
                "source_file_origin": "STREAM_ODS_WORKER",
                "voucher_code": "",
                "ledger_journal_id": None,
            }
        )
    return batch


def _emit_single_tick(
    *,
    mode: str,
    batch_idx: int,
    batch_size: int,
    settlement_date: str,
    showcase_cfg: Any,
) -> tuple[int, int, int, str]:
    """Execute one streaming tick in either `hot_only` or `full` real-clock mode."""
    if mode == "full":
        from scripts.showcase_engine import stream_real_clock_batch

        res = stream_real_clock_batch(config=showcase_cfg, batch_size=batch_size, sync_ods=True)
        generated = int(res.get("generated_rows", 0))
        landed = int(res.get("ods_landed_rows", 0))
        status_note = f"date={res.get('local_date')} status={res.get('status')}"
        return generated, landed, 0, status_note

    batch = generate_micro_batch(batch_idx, batch_size, settlement_date)
    res = stream_micro_batch_to_ods(batch)
    return (
        int(res["landed_rows"]),
        int(res["live_valid_rows"]),
        int(res["hot_dlq_rows"]),
        f"date={settlement_date}",
    )


def _push_with_retry_buffer(
    rows: list[dict[str, Any]],
    *,
    retry_buffer: BoundedODSRetryBuffer,
    ods_timeout: float,
) -> tuple[int, int, int]:
    """Drain buffered failed batches first, then push the current batch to ClickHouse Hot ODS."""
    drain_res = retry_buffer.drain(
        lambda buffered: stream_micro_batch_to_ods(buffered, verify_counts=False, timeout=ods_timeout)
    )
    res = stream_micro_batch_to_ods(rows, verify_counts=False, timeout=ods_timeout)
    return (
        int(res["landed_rows"]),
        int(res["live_valid_rows"]),
        int(res["hot_dlq_rows"]),
    ), drain_res["replayed_rows"]


def run_stream_worker(
    duration: float = 10.0,
    interval: float = 2.0,
    batch_size: int = 10,
    settlement_date: str = "2026-06-05",
    *,
    continuous: bool = False,
    mode: str = "hot_only",
    timezone_name: str | None = None,
    ods_timeout: float = 10.0,
    retry_buffer_max_batches: int = 20,
    alert_failure_threshold: int = 8,
    alert_lag_seconds: float = 180.0,
    balance_sync_interval: float = 60.0,
) -> None:
    global _STOP_REQUESTED
    _STOP_REQUESTED = False
    signal.signal(signal.SIGTERM, _handle_stop_signal)
    signal.signal(signal.SIGINT, _handle_stop_signal)

    print("=== TelcoPay NRT Stream Worker Starting ===")
    print(
        f"  Mode: {mode} | Continuous: {continuous} | Duration: {duration}s | "
        f"Interval: {interval}s | Batch Size: {batch_size} | Settlement Date: {settlement_date} | "
        f"ODS Timeout: {ods_timeout:.1f}s | Retry Buffer: {retry_buffer_max_batches} batches"
    )

    showcase_cfg = None
    if mode == "full":
        from scripts.showcase_engine import load_showcase_config, stream_real_clock_batch

        base_cfg = load_showcase_config()
        showcase_cfg = (
            dataclasses.replace(base_cfg, timezone_name=timezone_name)
            if timezone_name
            else base_cfg
        )

    try:
        bootstrap_hot_ods_schema()
    except Exception as exc:
        if not continuous:
            raise
        logger.warning("Initial ClickHouse Hot ODS bootstrap deferred (%s); will retry inside loop.", exc)

    retry_buffer = BoundedODSRetryBuffer(max_batches=retry_buffer_max_batches)
    health_tracker = NRTStreamHealthTracker(
        failure_threshold=alert_failure_threshold,
        max_lag_seconds=alert_lag_seconds,
    )

    start_time = time.time()
    last_balance_sync_mono: float | None = None
    batch_idx = 1
    total_landed = 0
    total_valid = 0
    total_dlq = 0

    while not _STOP_REQUESTED:
        elapsed = time.time() - start_time
        if not continuous and elapsed >= duration:
            break

        tick_start = time.time()
        effective_date = settlement_date
        try:
            if mode == "full":
                pg_res = stream_real_clock_batch(
                    config=showcase_cfg,
                    batch_size=batch_size,
                    sync_ods=False,
                    return_ods_rows=True,
                    ods_timeout=ods_timeout,
                )
                effective_date = str(pg_res.get("local_date") or settlement_date)
                ods_rows = list(pg_res.get("ods_rows") or [])
                note = f"date={effective_date} status={pg_res.get('status')}"
            else:
                ods_rows = generate_micro_batch(batch_idx, batch_size, settlement_date)
                note = f"date={settlement_date}"

            if ods_rows:
                try:
                    (landed, valid, dlq), replayed_now = _push_with_retry_buffer(
                        ods_rows,
                        retry_buffer=retry_buffer,
                        ods_timeout=ods_timeout,
                    )
                except Exception as ods_exc:
                    if not continuous:
                        raise
                    retry_buffer.enqueue(ods_rows)
                    health_tracker.record_failure(
                        f"ClickHouse ODS push failed: {ods_exc}",
                        buffer_stats=retry_buffer.stats(),
                        partition_date=effective_date,
                    )
                    logger.warning(
                        "Tick %d ClickHouse push failed (buffered=%db/%dr, retrying in %.1fs): %s",
                        batch_idx,
                        retry_buffer.pending_batches,
                        retry_buffer.pending_rows,
                        interval,
                        ods_exc,
                    )
                else:
                    health_tracker.record_success(
                        replayed_rows=replayed_now,
                        partition_date=effective_date,
                    )
                    tick_duration_ms = (time.time() - tick_start) * 1000
                    total_landed += landed
                    total_valid += valid
                    total_dlq += dlq

                    replay_note = f" | Replayed: {replayed_now}" if replayed_now else ""
                    print(
                        f"  [Tick {batch_idx:04d} | +{elapsed:06.1f}s | {note}] "
                        f"Landed: {landed:2d} | Live Valid: {valid:2d} | Hot DLQ: {dlq:2d}"
                        f"{replay_note} | Latency: {tick_duration_ms:.1f}ms",
                        flush=True,
                    )

                    if mode == "full" and balance_sync_interval > 0:
                        now_mono = time.monotonic()
                        if last_balance_sync_mono is None or (now_mono - last_balance_sync_mono) >= balance_sync_interval:
                            last_balance_sync_mono = now_mono
                            try:
                                sync_live_deposit_balances_to_ods(timeout=ods_timeout)
                            except Exception as bal_exc:
                                logger.warning("Periodic deposit balance sync skipped: %s", bal_exc)
            else:
                if mode == "full" and retry_buffer.pending_batches > 0:
                    try:
                        drain_res = retry_buffer.drain(
                            lambda buffered: stream_micro_batch_to_ods(
                                buffered, verify_counts=False, timeout=ods_timeout
                            )
                        )
                        health_tracker.record_success(
                            replayed_rows=drain_res["replayed_rows"],
                            partition_date=effective_date,
                        )
                    except Exception as drain_exc:
                        health_tracker.record_failure(
                            f"ClickHouse retry drain failed: {drain_exc}",
                            buffer_stats=retry_buffer.stats(),
                            partition_date=effective_date,
                        )
                        logger.warning("Tick %d buffered drain failed: %s", batch_idx, drain_exc)
                tick_duration_ms = (time.time() - tick_start) * 1000
                print(
                    f"  [Tick {batch_idx:04d} | +{elapsed:06.1f}s | {note}] "
                    f"Landed:  0 | Live Valid:  0 | Hot DLQ:  0 | Latency: {tick_duration_ms:.1f}ms",
                    flush=True,
                )
        except Exception as exc:
            if not continuous:
                raise
            health_tracker.record_failure(
                str(exc),
                buffer_stats=retry_buffer.stats(),
                partition_date=effective_date,
            )
            logger.warning("Tick %d encountered transient error (retrying in %.1fs): %s", batch_idx, interval, exc)

        batch_idx += 1
        remaining = interval - (time.time() - tick_start)
        if remaining > 0:
            time.sleep(remaining)

    try:
        parts_health = check_active_parts_health("ods")
        health_line = (
            f"  Active Parts Health (ODS): {parts_health['total_active_parts']} active parts "
            f"[{parts_health['status']} | threshold: {parts_health['max_threshold']}]"
        )
    except Exception as exc:
        health_line = f"  Active Parts Health check skipped on exit: {exc}"

    print("=== Stream Worker Finished Cleanly ===")
    print(
        f"  Summary: {total_landed} landed rows, {total_valid} valid rows, "
        f"{total_dlq} DLQ rows across {batch_idx - 1} ticks "
        f"(replayed={retry_buffer.replayed_rows}, dropped={retry_buffer.dropped_rows})."
    )
    print(health_line)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    parser = argparse.ArgumentParser(description="TelcoPay NRT Hot ODS Stream Worker")
    parser.add_argument("--duration", type=float, default=10.0, help="Total stream duration in seconds")
    parser.add_argument("--interval", type=float, default=2.0, help="Interval between ticks in seconds")
    parser.add_argument("--batch-size", type=int, default=10, help="Number of records per micro-batch")
    parser.add_argument(
        "--settlement-date",
        type=str,
        default=datetime.date.today().strftime("%Y-%m-%d"),
        help="Settlement date for streaming transactions in hot_only mode (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Run indefinitely until SIGTERM/SIGINT, automatically rolling over at midnight.",
    )
    parser.add_argument(
        "--mode",
        choices=["hot_only", "full"],
        default="hot_only",
        help="hot_only writes to ClickHouse ods.rt_events_hot; full commits PG OLTP + Double-Entry Ledger + ODS.",
    )
    parser.add_argument(
        "--timezone",
        type=str,
        default=os.environ.get("SHOWCASE_TIMEZONE", "Asia/Jakarta"),
        help="Timezone for real-clock daily rollovers in full mode (default: Asia/Jakarta).",
    )
    parser.add_argument(
        "--ods-timeout",
        type=float,
        default=float(os.environ.get("ODS_STREAM_TIMEOUT_SECONDS", "10.0")),
        help="HTTP timeout in seconds for ClickHouse NRT pushes (default: 10.0).",
    )
    parser.add_argument(
        "--retry-buffer-max-batches",
        type=int,
        default=int(os.environ.get("ODS_RETRY_BUFFER_MAX_BATCHES", "20")),
        help="Maximum failed micro-batches retained in memory for transient blip replay (default: 20).",
    )
    parser.add_argument(
        "--alert-failure-threshold",
        type=int,
        default=int(os.environ.get("ODS_ALERT_FAILURE_THRESHOLD", "8")),
        help="Consecutive failed ticks before paging CRITICAL alert (default: 8).",
    )
    parser.add_argument(
        "--alert-lag-seconds",
        type=float,
        default=float(os.environ.get("ODS_ALERT_LAG_SECONDS", "180.0")),
        help="Seconds since last healthy NRT push before paging CRITICAL alert (default: 180.0).",
    )
    parser.add_argument(
        "--balance-sync-interval",
        type=float,
        default=float(os.environ.get("ODS_BALANCE_SYNC_INTERVAL_SECONDS", "60.0")),
        help="Seconds between lightweight PG->ODS deposit balance snapshots in full mode (default: 60.0).",
    )
    args = parser.parse_args()

    run_stream_worker(
        duration=args.duration,
        interval=args.interval,
        batch_size=args.batch_size,
        settlement_date=args.settlement_date,
        continuous=args.continuous,
        mode=args.mode,
        timezone_name=args.timezone,
        ods_timeout=args.ods_timeout,
        retry_buffer_max_batches=args.retry_buffer_max_batches,
        alert_failure_threshold=args.alert_failure_threshold,
        alert_lag_seconds=args.alert_lag_seconds,
        balance_sync_interval=args.balance_sync_interval,
    )


if __name__ == "__main__":
    main()

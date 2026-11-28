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
import dataclasses
import datetime
import logging
import os
import pathlib
import signal
import sys
import time
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
from telcopay_orchestration.ops.ods_promoter import (
    check_active_parts_health,
    stream_micro_batch_to_ods,
)

logger = logging.getLogger("telcopay.stream_worker")
_STOP_REQUESTED = False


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


def run_stream_worker(
    duration: float = 10.0,
    interval: float = 2.0,
    batch_size: int = 10,
    settlement_date: str = "2026-06-05",
    *,
    continuous: bool = False,
    mode: str = "hot_only",
    timezone_name: str | None = None,
) -> None:
    global _STOP_REQUESTED
    _STOP_REQUESTED = False
    signal.signal(signal.SIGTERM, _handle_stop_signal)
    signal.signal(signal.SIGINT, _handle_stop_signal)

    print("=== TelcoPay NRT Stream Worker Starting ===")
    print(
        f"  Mode: {mode} | Continuous: {continuous} | Duration: {duration}s | "
        f"Interval: {interval}s | Batch Size: {batch_size} | Settlement Date: {settlement_date}"
    )

    showcase_cfg = None
    if mode == "full":
        from scripts.showcase_engine import load_showcase_config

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

    start_time = time.time()
    batch_idx = 1
    total_landed = 0
    total_valid = 0
    total_dlq = 0

    while not _STOP_REQUESTED:
        elapsed = time.time() - start_time
        if not continuous and elapsed >= duration:
            break

        tick_start = time.time()
        try:
            landed, valid, dlq, note = _emit_single_tick(
                mode=mode,
                batch_idx=batch_idx,
                batch_size=batch_size,
                settlement_date=settlement_date,
                showcase_cfg=showcase_cfg,
            )
            tick_duration_ms = (time.time() - tick_start) * 1000
            total_landed += landed
            total_valid += valid
            total_dlq += dlq

            print(
                f"  [Tick {batch_idx:04d} | +{elapsed:06.1f}s | {note}] "
                f"Landed: {landed:2d} | Live Valid: {valid:2d} | Hot DLQ: {dlq:2d} | "
                f"Latency: {tick_duration_ms:.1f}ms",
                flush=True,
            )
        except Exception as exc:
            if not continuous:
                raise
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
        f"{total_dlq} DLQ rows across {batch_idx - 1} ticks."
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
    args = parser.parse_args()

    run_stream_worker(
        duration=args.duration,
        interval=args.interval,
        batch_size=args.batch_size,
        settlement_date=args.settlement_date,
        continuous=args.continuous,
        mode=args.mode,
        timezone_name=args.timezone,
    )


if __name__ == "__main__":
    main()

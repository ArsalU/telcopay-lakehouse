#!/usr/bin/env python3
"""
scripts/benchmark_e2_ceiling.py
===============================
TelcoPay Lakehouse - Constrained Local e2-medium Ceiling Profiler.

Runs progressive multi-day volume levels against the locally constrained Docker
Compose stack (`docker-compose.yaml` + `deploy/docker-compose.e2-sim.yml`),
recording wall time, peak container RSS / %, OOMKilled flags, ClickHouse peak
per-query memory, and EOD reconciliation status across each step.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

TRACKED_CONTAINERS = (
    "telcopay_dagster",
    "telcopay_clickhouse",
    "telcopay_source_postgres",
    "telcopay_master_api",
    "telcopay_minio",
)

_SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGT]?i?B)\s*$", re.IGNORECASE)
_UNIT_MIB = {
    "B": 1 / (1024 * 1024),
    "KB": 1000 / (1024 * 1024),
    "KIB": 1 / 1024,
    "MB": (1000 * 1000) / (1024 * 1024),
    "MIB": 1.0,
    "GB": (1000 * 1000 * 1000) / (1024 * 1024),
    "GIB": 1024.0,
    "TB": (1000**4) / (1024 * 1024),
    "TIB": 1024.0 * 1024.0,
}


def parse_size_mib(raw: str) -> float:
    """Parse a Docker size string like '349.1MiB' or '1.807GiB' into MiB."""
    match = _SIZE_RE.match(raw)
    if not match:
        return 0.0
    value = float(match.group(1))
    unit = match.group(2).upper()
    return value * _UNIT_MIB.get(unit, 0.0)


def inspect_container_constraints() -> dict[str, dict[str, Any]]:
    """Verify configured cgroup memory/CPU caps and OOM status for local containers."""
    cmd = [
        "docker",
        "inspect",
        "--format",
        "{{.Name}}|{{.State.Status}}|{{.State.OOMKilled}}|{{.HostConfig.Memory}}|{{.HostConfig.MemorySwap}}|{{.HostConfig.NanoCpus}}",
        *TRACKED_CONTAINERS,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"docker inspect failed: {res.stderr.strip()}")

    info: dict[str, dict[str, Any]] = {}
    for line in res.stdout.strip().splitlines():
        parts = line.split("|")
        if len(parts) != 6:
            continue
        name = parts[0].lstrip("/")
        mem_bytes = int(parts[3] or 0)
        swap_bytes = int(parts[4] or 0)
        nano_cpus = int(parts[5] or 0)
        info[name] = {
            "status": parts[1],
            "oom_killed": parts[2].lower() == "true",
            "mem_limit_mib": round(mem_bytes / (1024 * 1024), 1),
            "swap_limit_mib": round(swap_bytes / (1024 * 1024), 1),
            "cpus": round(nano_cpus / 1_000_000_000, 2) if nano_cpus else 0.0,
        }
    return info


class ContainerPeakSampler:
    """Background `docker stats --no-stream` sampler capturing peak container memory."""

    def __init__(self, interval_sec: float = 1.0) -> None:
        self.interval_sec = interval_sec
        self.peaks_mib: dict[str, float] = dict.fromkeys(TRACKED_CONTAINERS, 0.0)
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> dict[str, float]:
        self._stop_event.set()
        self._thread.join(timeout=5.0)
        return dict(self.peaks_mib)

    def _run(self) -> None:
        while not self._stop_event.is_set():
            res = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}|{{.MemUsage}}",
                    *TRACKED_CONTAINERS,
                ],
                capture_output=True,
                text=True,
            )
            if res.returncode == 0:
                for line in res.stdout.strip().splitlines():
                    if "|" not in line:
                        continue
                    name, mem_usage = line.split("|", 1)
                    used_raw = mem_usage.split("/", 1)[0].strip()
                    used_mib = parse_size_mib(used_raw)
                    if used_mib > self.peaks_mib.get(name, 0.0):
                        self.peaks_mib[name] = round(used_mib, 1)
            self._stop_event.wait(self.interval_sec)


def _isolated_env() -> dict[str, str]:
    env = os.environ.copy()
    env["TELCOPAY_ENV"] = "local"
    env.setdefault("CLICKHOUSE_HOST", "127.0.0.1")
    env.setdefault("CLICKHOUSE_PORT", "8123")
    env.setdefault("CLICKHOUSE_USER", "default")
    env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
    env["DISCORD_ALERTS_WEBHOOK_URL"] = ""
    env["DISCORD_ACTIVITY_WEBHOOK_URL"] = ""
    env["ENABLE_SHOWCASE_SCHEDULES"] = "false"
    return env


def _run_dagster_partition(partition_date: str, timeout_sec: int = 1800) -> tuple[str, float]:
    from scripts.dagster_runner import launch_daily_run, wait_for_run

    t0 = time.perf_counter()
    res = launch_daily_run(partition_date)
    launch_info = res.get("data", {}).get("launchRun", {})
    if launch_info.get("__typename") != "LaunchRunSuccess":
        raise RuntimeError(f"Failed launching Dagster run: {launch_info}")
    run_id = launch_info["run"]["runId"]
    status = wait_for_run(run_id, timeout_sec=timeout_sec)
    return status, time.perf_counter() - t0


def _query_peak_ch_query_mib(since_ts: int) -> float:
    from scripts.seed_multi_source import execute_clickhouse_sql

    try:
        execute_clickhouse_sql("SYSTEM FLUSH LOGS")
        sql = (
            "SELECT round(max(memory_usage) / 1048576.0, 1) "
            "FROM system.query_log "
            f"WHERE type = 'QueryFinish' AND event_time >= toDateTime({since_ts})"
        )
        out = execute_clickhouse_sql(sql)
        return float(out or 0.0)
    except Exception:
        return 0.0


def _query_recon_status(partition_date: str) -> str:
    from scripts.seed_multi_source import execute_clickhouse_sql

    try:
        sql = (
            "SELECT recon_status FROM quarantine.audit_eod_latest "
            f"WHERE settlement_date = toDate('{partition_date}') LIMIT 1"
        )
        return execute_clickhouse_sql(sql) or "NOT_FOUND"
    except Exception as exc:
        return f"ERR:{str(exc)[:40]}"


def _query_storage_and_swap_metrics() -> dict[str, Any]:
    """Collect ClickHouse disk/parts, Postgres DB size & row counts, and container swap bytes."""
    from scripts.seed_multi_source import execute_clickhouse_sql

    ch_disk_mib = 0.0
    ch_parts = 0
    try:
        ch_stats = execute_clickhouse_sql(
            "SELECT round(sum(bytes_on_disk) / 1048576.0, 2), count() "
            "FROM system.parts WHERE active = 1 AND database IN ('raw', 'silver', 'gold', 'quarantine', 'dbt_telcopay')"
        )
        if "\t" in ch_stats:
            d_raw, p_raw = ch_stats.split("\t", 1)
            ch_disk_mib = float(d_raw or 0.0)
            ch_parts = int(p_raw or 0)
    except Exception:
        pass

    pg_db_mib = 0.0
    pg_postings = 0
    try:
        pg_proc = subprocess.run(
            [
                "docker",
                "exec",
                "telcopay_source_postgres",
                "psql",
                "-U",
                "oltp_admin",
                "-d",
                "telcopay_oltp",
                "-Atc",
                "SELECT round(pg_database_size('telcopay_oltp') / 1048576.0, 2), (SELECT count(*) FROM public.postings);",
            ],
            capture_output=True,
            text=True,
        )
        if pg_proc.returncode == 0 and "|" in pg_proc.stdout:
            sz_s, post_s = pg_proc.stdout.strip().splitlines()[-1].split("|", 1)
            pg_db_mib = float(sz_s or 0.0)
            pg_postings = int(post_s or 0)
    except Exception:
        pass

    swap_mib: dict[str, float] = {}
    for c_name in ("telcopay_dagster", "telcopay_clickhouse", "telcopay_source_postgres"):
        try:
            sw = subprocess.run(
                ["docker", "exec", c_name, "cat", "/sys/fs/cgroup/memory.swap.current"],
                capture_output=True,
                text=True,
            )
            if sw.returncode == 0 and sw.stdout.strip().isdigit():
                swap_mib[c_name] = round(int(sw.stdout.strip()) / (1024 * 1024), 1)
        except Exception:
            pass

    return {
        "ch_disk_mib": ch_disk_mib,
        "ch_active_parts": ch_parts,
        "pg_db_mib": pg_db_mib,
        "pg_postings": pg_postings,
        "swap_mib": swap_mib,
    }


def _reset_clean_benchmark_slate() -> None:
    """Clear leftover ClickHouse databases, Iceberg tables, and CSV drops so each stage is isolated."""
    from dlt_ingest.iceberg_catalog import drop_iceberg_table, get_iceberg_catalog
    from scripts.seed_multi_source import execute_clickhouse_sql

    drops_dir = REPO_ROOT / "data" / "drops"
    if drops_dir.exists():
        for csv_path in drops_dir.rglob("*.csv"):
            try:
                csv_path.unlink()
            except OSError:
                pass

    for db_name in ("ods", "gold", "silver", "quarantine", "dbt_telcopay", "ops", "raw"):
        try:
            execute_clickhouse_sql(f"DROP DATABASE IF EXISTS {db_name} SYNC")
        except Exception as exc:
            print(f"[WARN] Could not drop ClickHouse DB {db_name}: {exc}", file=sys.stderr)

    try:
        cat = get_iceberg_catalog()
        existing_ns = {ns[0] if isinstance(ns, tuple) else str(ns) for ns in cat.list_namespaces()}
        for ns in ("bronze", "quarantine"):
            if ns not in existing_ns:
                continue
            for ident in list(cat.list_tables(ns)):
                tbl_name = ident[-1] if isinstance(ident, tuple) else str(ident).split(".", 1)[-1]
                try:
                    drop_iceberg_table(ns, tbl_name, catalog=cat)
                except Exception as exc:
                    print(f"[WARN] Could not drop Iceberg table {ident}: {exc}", file=sys.stderr)
    except Exception as exc:
        print(f"[WARN] Could not inspect/clear Iceberg catalog: {exc}", file=sys.stderr)


def run_benchmark_level(days: int, rows_per_day: int, timeout_sec: int) -> dict[str, Any]:
    _reset_clean_benchmark_slate()
    env = _isolated_env()
    start_ts = int(time.time())
    sampler = ContainerPeakSampler(interval_sec=1.0)
    sampler.start()

    seed_elapsed = 0.0
    dagster_elapsed = 0.0
    dagster_status = "NOT_RUN"
    recon_status = "SKIPPED"
    per_day_runs: list[dict[str, Any]] = []
    error_note = ""

    try:
        t0 = time.perf_counter()
        seed_proc = subprocess.run(
            [
                sys.executable,
                "scripts/seed_multi_source.py",
                "--days",
                str(days),
                "--rows-per-day",
                str(rows_per_day),
                "--anomaly-mode",
                "NONE",
                "--skip-clickhouse",
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )
        seed_elapsed = time.perf_counter() - t0
        if seed_proc.returncode != 0:
            error_note = (seed_proc.stderr or seed_proc.stdout)[-300:].strip()
            raise RuntimeError(f"Seeder failed (rc={seed_proc.returncode})")

        for day_offset in range(days):
            part_date = (datetime.date(2026, 6, 1) + datetime.timedelta(days=day_offset)).isoformat()
            st, el = _run_dagster_partition(part_date, timeout_sec=timeout_sec)
            rc = _query_recon_status(part_date) if st == "SUCCESS" else "SKIPPED"
            dagster_elapsed += el
            per_day_runs.append(
                {
                    "date": part_date,
                    "status": st,
                    "sec": round(el, 2),
                    "recon": rc,
                }
            )
            if st != "SUCCESS":
                break

        dagster_status = (
            "SUCCESS"
            if len(per_day_runs) == days and all(r["status"] == "SUCCESS" for r in per_day_runs)
            else (per_day_runs[-1]["status"] if per_day_runs else "FAILED")
        )
        recon_status = (
            "RECONCILED"
            if len(per_day_runs) == days and all(r["recon"] == "RECONCILED" for r in per_day_runs)
            else (per_day_runs[-1]["recon"] if per_day_runs else "FAILED")
        )
    except Exception as exc:
        if not error_note:
            error_note = str(exc)
        dagster_status = "FAILED"
        recon_status = "FAILED"
    finally:
        peaks = sampler.stop()

    constraints = inspect_container_constraints()
    oom_containers = [name for name, st in constraints.items() if st["oom_killed"]]
    ch_query_mib = _query_peak_ch_query_mib(start_ts)
    extra = _query_storage_and_swap_metrics()
    total_tx = days * rows_per_day

    return {
        "days": days,
        "rows_per_day": rows_per_day,
        "total_tx": total_tx,
        "pg_postings": extra["pg_postings"],
        "seed_sec": round(seed_elapsed, 2),
        "seed_tx_per_sec": round(total_tx / max(seed_elapsed, 0.01), 1),
        "dagster_sec": round(dagster_elapsed, 2),
        "dagster_status": dagster_status,
        "recon_status": recon_status,
        "per_day_runs": per_day_runs,
        "peak_dagster_mib": peaks.get("telcopay_dagster", 0.0),
        "peak_clickhouse_mib": peaks.get("telcopay_clickhouse", 0.0),
        "peak_postgres_mib": peaks.get("telcopay_source_postgres", 0.0),
        "peak_ch_query_mib": ch_query_mib,
        "pg_db_mib": extra["pg_db_mib"],
        "ch_disk_mib": extra["ch_disk_mib"],
        "ch_active_parts": extra["ch_active_parts"],
        "swap_mib": extra["swap_mib"],
        "oom_containers": oom_containers,
        "error_note": error_note,
    }


def _parse_level_spec(spec: str, default_days: int) -> tuple[int, int]:
    """Parse either `<rows_per_day>` or `<days>x<rows_per_day>` level specs."""
    cleaned = spec.strip().lower()
    if "x" in cleaned:
        d_raw, r_raw = cleaned.split("x", 1)
        return max(1, int(d_raw)), int(r_raw)
    return max(1, default_days), int(cleaned)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Progressive stress benchmark under local GCP e2-medium container caps"
    )
    parser.add_argument("--days", type=int, default=1, help="Days per level (default: 1)")
    parser.add_argument(
        "--levels",
        type=str,
        nargs="+",
        default=["10000", "50000", "100000"],
        help="Rows/day or <days>x<rows_per_day> specs (default: 10000 50000 100000)",
    )
    parser.add_argument("--timeout", type=int, default=1800, help="Dagster run timeout seconds (default: 1800)")
    parser.add_argument("--stop-on-fail", action="store_true", help="Stop ladder on first OOM or Dagster failure")
    args = parser.parse_args(argv)

    os.environ["TELCOPAY_ENV"] = "local"
    os.environ.setdefault("CLICKHOUSE_HOST", "127.0.0.1")
    os.environ.setdefault("CLICKHOUSE_PORT", "8123")
    os.environ.setdefault("CLICKHOUSE_USER", "default")
    os.environ.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")

    constraints = inspect_container_constraints()
    print("=== Constrained Container Cgroup Verification ===")
    for name, st in constraints.items():
        print(
            f"  {name:<26} | status={st['status']:<7} | mem_limit={st['mem_limit_mib']:>7.1f} MiB "
            f"| swap_limit={st['swap_limit_mib']:>7.1f} MiB | cpus={st['cpus']:.2f} | oom={st['oom_killed']}"
        )
        if st["status"] != "running" or st["mem_limit_mib"] <= 0:
            print(f"[ERROR] {name} is missing e2-sim memory constraints or not running!", file=sys.stderr)
            return 1

    results: list[dict[str, Any]] = []
    for raw_spec in args.levels:
        level_days, rows_per_day = _parse_level_spec(str(raw_spec), args.days)
        print(
            f"\n>>> Benchmarking {level_days} day(s) x {rows_per_day:,} rows/day "
            f"({level_days * rows_per_day:,} tx total)..."
        )
        res = run_benchmark_level(level_days, rows_per_day, args.timeout)
        results.append(res)
        print(
            f"    seed={res['seed_sec']}s ({res['seed_tx_per_sec']} tx/s) | postings={res['pg_postings']:,} | "
            f"dagster={res['dagster_status']} ({res['dagster_sec']}s) | "
            f"peak_dagster={res['peak_dagster_mib']} MiB | peak_ch={res['peak_clickhouse_mib']} MiB "
            f"(query={res['peak_ch_query_mib']} MiB) | peak_pg={res['peak_postgres_mib']} MiB | "
            f"disk(pg={res['pg_db_mib']}M, ch={res['ch_disk_mib']}M/{res['ch_active_parts']}p) | "
            f"swap={res['swap_mib']} | oom={res['oom_containers']} | recon={res['recon_status']}"
        )
        if res["error_note"]:
            print(f"    note: {res['error_note']}")
        if args.stop_on_fail and (res["oom_containers"] or res["dagster_status"] != "SUCCESS"):
            print("Stopping ladder on first failure (--stop-on-fail).")
            break

    print("\n=== e2-medium Simulation Ceiling Summary ===")
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

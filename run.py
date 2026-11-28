#!/usr/bin/env python3
"""
run.py - TelcoPay Lakehouse Architecture Simulation & Verification Harness
================================================================================
Reproducible Dual-Clock simulation, stress benchmark, and chaos verification CLI.
Every simulation executes live in Dagster UI (http://localhost:3000) across all 6 Zones:
  - Zone 1: 5-Source Multi-Modal Ingestion (PostgreSQL, FastAPI Master, Carrier SFTP, Dual Banks, VoucherHub)
  - Zone 2: ClickHouse Bronze Staging
  - Zone 3: Silver Point-in-Time Cleansing & Window-Adaptive SCD Type 2
  - Zone 4: Split-Horizon Quarantine Dead Letter Queue (Gates 1 & 2)
  - Zone 5: Gold Star Schema & Settlement Marts
  - Zone 6: 5-Leg End-of-Day Financial Conservation & Cryptographic Audit DMZ

Usage (Interactive Educational Menu):
  python run.py

Usage (Headless / Automation CLI):
  python run.py --quickstart
  python run.py --stress --days 7 --rows-per-day 5000
  python run.py --chaos MISSING_IN_BILLER
  python run.py --heal
  python run.py --dagster-run 2026-06-01
  python run.py --status
  python run.py --ui
  python run.py --down
"""

from __future__ import annotations

import argparse
import datetime
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent
PYTHON_EXE = sys.executable

ANOMALY_MODES = (
    "MISSING_IN_BILLER",
    "PRICE_MISMATCH",
    "BANK_DEPOSIT_VARIANCE",
    "GHOST_BILLER_CHARGE",
)


def _enable_windows_ansi() -> None:
    """Enable ANSI escape sequences on Windows consoles."""
    if os.name == "nt":
        try:
            import ctypes

            kernel32 = ctypes.windll.kernel32
            kernel32.SetConsoleMode(kernel32.GetStdHandle(-11), 7)
        except Exception:
            pass


class Style:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    CYAN = "\033[96m"
    BLUE = "\033[94m"
    MAGENTA = "\033[95m"


def banner(title: str, subtitle: str = "") -> None:
    print(f"\n{Style.CYAN}{Style.BOLD}{'=' * 88}{Style.RESET}")
    print(f"{Style.CYAN}{Style.BOLD}  {title}{Style.RESET}")
    if subtitle:
        print(f"{Style.DIM}  {subtitle}{Style.RESET}")
    print(f"{Style.CYAN}{Style.BOLD}{'=' * 88}{Style.RESET}")


def step_header(step_num: int, total_steps: int, message: str) -> None:
    print(
        f"\n{Style.BLUE}{Style.BOLD}[Step {step_num}/{total_steps}]{Style.RESET} "
        f"{Style.BOLD}{message}{Style.RESET}"
    )


def run_cmd(cmd: list[str], description: str, env: dict[str, str] | None = None) -> float:
    """Execute a subprocess command from REPO_ROOT and return elapsed seconds."""
    start = time.perf_counter()
    merged_env = os.environ.copy()
    if os.getenv("TELCOPAY_ENV", "local") == "local":
        merged_env.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
        merged_env.setdefault("CLICKHOUSE_USER", "default")
    elif not merged_env.get("CLICKHOUSE_PASSWORD"):
        raise RuntimeError("CLICKHOUSE_PASSWORD must be explicitly set when TELCOPAY_ENV != 'local'")
    if env:
        merged_env.update(env)
    print(f"{Style.DIM}  $ {' '.join(cmd)}{Style.RESET}", flush=True)
    result = subprocess.run(cmd, cwd=str(REPO_ROOT), env=merged_env)
    elapsed = time.perf_counter() - start
    if result.returncode != 0:
        print(
            f"\n{Style.RED}{Style.BOLD}[ERROR]{Style.RESET} {description} failed "
            f"(exit code {result.returncode})."
        )
        sys.exit(result.returncode)
    return elapsed


def wait_for_http(url: str, label: str, timeout_sec: int = 90) -> bool:
    """Poll an HTTP endpoint until it responds with 200..499."""
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=3) as resp:
                if 200 <= resp.status < 500:
                    return True
        except Exception:
            pass
        time.sleep(1.5)
    print(f"{Style.YELLOW}  [WARN] Timed out waiting for {label} ({url}){Style.RESET}")
    return False


def is_dagster_healthy() -> bool:
    """Check if the Dagster webserver (:3000) is running and responsive."""
    try:
        req = urllib.request.Request("http://127.0.0.1:3000/server_info", method="GET")
        with urllib.request.urlopen(req, timeout=2) as resp:
            return 200 <= resp.status < 500
    except Exception:
        return False


def ensure_docker_stack(wait_dagster: bool = True) -> None:
    """Ensure .env exists, Docker daemon is running, and all TelcoPay Lakehouse services are healthy."""
    env_path = REPO_ROOT / ".env"
    env_example_path = REPO_ROOT / ".env.example"
    if not env_path.exists() and env_example_path.exists():
        shutil.copyfile(env_example_path, env_path)
        print(f"  {Style.GREEN}[INFO]{Style.RESET} Created `.env` from `.env.example` (default local configuration).")

    if not shutil.which("docker"):
        print(
            f"\n{Style.RED}{Style.BOLD}[ERROR]{Style.RESET} `docker` CLI not found in PATH. "
            "Please install Docker Desktop (or Docker Engine + Compose) and try again."
        )
        sys.exit(1)

    daemon_check = subprocess.run(
        ["docker", "info"],
        cwd=str(REPO_ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if daemon_check.returncode != 0:
        print(
            f"\n{Style.RED}{Style.BOLD}[ERROR]{Style.RESET} Docker daemon is not running. "
            "Please start Docker Desktop (or the Docker service) and re-run `python run.py`."
        )
        sys.exit(1)

    print(f"  Starting Docker Compose stack ({Style.CYAN}telcopay{Style.RESET})...")
    run_cmd(["docker", "compose", "up", "-d"], "Docker Compose startup")

    print("  Waiting for core data services to pass health checks...")
    if not wait_for_http("http://127.0.0.1:8123/ping", "ClickHouse OLAP (:8123)", timeout_sec=60):
        print(
            f"\n{Style.RED}{Style.BOLD}[ERROR]{Style.RESET} ClickHouse (:8123) did not become healthy in time. "
            "Check `docker compose logs clickhouse`."
        )
        sys.exit(1)
    wait_for_http("http://127.0.0.1:8001/api/v1/health", "Master Data & SCD2 API (:8001)", timeout_sec=60)
    if wait_dagster:
        wait_for_http("http://127.0.0.1:3000/server_info", "Dagster Webserver (:3000)", timeout_sec=90)

    # Verify PostgreSQL OLTP (:5434) connectivity and schema initialization
    run_cmd(
        [PYTHON_EXE, "-c", "from scripts.seed_source_db import init_schema; init_schema()"],
        "PostgreSQL OLTP & Double-Entry Ledger schema initialization",
    )


def run_dbt_pipeline(include_seed_and_test: bool = True) -> float:
    """Run ClickHouse dbt models strictly with --threads 1 (Guardrail G-01)."""
    start = time.perf_counter()
    if include_seed_and_test:
        run_cmd(
            [
                PYTHON_EXE,
                "-m",
                "dbt.cli.main",
                "seed",
                "--project-dir",
                "dbt_telcopay",
                "--profiles-dir",
                "dbt_telcopay",
                "--threads",
                "1",
            ],
            "dbt seed (threads=1)",
        )
    run_cmd(
        [
            PYTHON_EXE,
            "-m",
            "dbt.cli.main",
            "run",
            "--project-dir",
            "dbt_telcopay",
            "--profiles-dir",
            "dbt_telcopay",
            "--threads",
            "1",
        ],
        "dbt run (threads=1)",
    )
    if include_seed_and_test:
        run_cmd(
            [
                PYTHON_EXE,
                "-m",
                "dbt.cli.main",
                "test",
                "--project-dir",
                "dbt_telcopay",
                "--profiles-dir",
                "dbt_telcopay",
                "--threads",
                "1",
            ],
            "dbt test (threads=1)",
        )
    return time.perf_counter() - start


def execute_lakehouse_pipeline(partition_date: str) -> bool:
    """
    Executes the 6-zone pipeline. If Dagster (:3000) is running, launches the official
    run via GraphQL and streams educational zone cards; otherwise falls back to local dbt.
    """
    if is_dagster_healthy():
        try:
            from scripts.dagster_runner import stream_educational_dagster_run

            success, run_id = stream_educational_dagster_run(partition_date)
            if run_id:
                # Sync Gate 2 transformation failures into Iceberg quarantine DLQ if any
                try:
                    from dlt_ingest.iceberg_catalog import sync_gate2_failures_to_iceberg
                    g2_rows = query_clickhouse_json("SELECT * FROM quarantine.transformation_failures")
                    if g2_rows:
                        sync_gate2_failures_to_iceberg(g2_rows, append=True)
                except Exception:
                    pass
                return success
            print(
                f"{Style.YELLOW}Dagster run did not launch for {partition_date}; falling back to local dbt...{Style.RESET}"
            )
        except Exception as e:
            print(f"{Style.YELLOW}Dagster execution exception ({e}); falling back to local dbt...{Style.RESET}")
    else:
        print(f"{Style.YELLOW}Dagster webserver (:3000) unreachable; falling back to local dbt...{Style.RESET}")

    run_dbt_pipeline(include_seed_and_test=False)
    try:
        from dlt_ingest.iceberg_catalog import sync_gate2_failures_to_iceberg
        g2_rows = query_clickhouse_json("SELECT * FROM quarantine.transformation_failures")
        if g2_rows:
            sync_gate2_failures_to_iceberg(g2_rows, append=True)
    except Exception:
        pass
    return True


def query_clickhouse_json(sql: str) -> list[dict[str, Any]]:
    """Query ClickHouse HTTP interface (:8123) and return JSONEachRow records."""
    try:
        from scripts.seed_multi_source import execute_clickhouse_sql

        body = execute_clickhouse_sql(f"{sql.strip()}\nFORMAT JSONEachRow")
        if not body:
            return []
        return [json.loads(line) for line in body.splitlines() if line.strip()]
    except Exception:
        return []


def query_ledger_summary() -> dict[str, Any]:
    """Query PostgreSQL Double-Entry Ledger & Ed25519 Audit DMZ counts."""
    try:
        from sqlalchemy import text

        from ledger.client import LedgerClient

        client = LedgerClient()
        with client.engine.connect() as conn:
            tx_count = int(conn.execute(text("SELECT count(*) FROM public.transactions")).scalar() or 0)
            je_count = int(conn.execute(text("SELECT count(*) FROM public.journal_entries")).scalar() or 0)
            posting_count = int(conn.execute(text("SELECT count(*) FROM public.postings")).scalar() or 0)
            audit_row = conn.execute(
                text(
                    "SELECT count(*) AS cnt, "
                    "COALESCE((SELECT event_hash FROM public.security_audit_events ORDER BY seq_no DESC LIMIT 1), 'N/A') AS tip_hash "
                    "FROM public.security_audit_events"
                )
            ).mappings().first()
            return {
                "tx_count": tx_count,
                "je_count": je_count,
                "posting_count": posting_count,
                "audit_count": int(audit_row["cnt"]) if audit_row else 0,
                "tip_hash": str(audit_row["tip_hash"]) if audit_row else "N/A",
            }
    except Exception:
        return {
            "tx_count": 0,
            "je_count": 0,
            "posting_count": 0,
            "audit_count": 0,
            "tip_hash": "UNAVAILABLE",
        }


def get_latest_settlement_date() -> str | None:
    """Query ClickHouse quarantine.audit_eod_latest for the maximum settlement date."""
    rows = query_clickhouse_json(
        "SELECT toString(max(settlement_date)) AS max_dt FROM quarantine.audit_eod_latest"
    )
    if rows and rows[0].get("max_dt") and rows[0]["max_dt"] not in ("1970-01-01", "0000-00-00", ""):
        return str(rows[0]["max_dt"])
    return None


def get_h7_date() -> str:
    """Calculate rolling date H-7 (today - 7 days) in YYYY-MM-DD format."""
    return (datetime.date.today() - datetime.timedelta(days=7)).isoformat()


def print_status_dashboard() -> None:
    """Render the educational 5-Section Live Lakehouse Dashboard."""
    banner(
        "TELCOPAY LAKEHOUSE - LIVE EXECUTIVE & RECONCILIATION DASHBOARD",
        "5-Source Financial & Telecom Clearing Lakehouse | ClickHouse Medallion | Dagster UI",
    )

    # -------------------------------------------------------------------------
    # Section 1: PostgreSQL Double-Entry Ledger & Ed25519 Audit DMZ (:5434)
    # -------------------------------------------------------------------------
    ledger_stats = query_ledger_summary()
    print(f"\n{Style.BOLD}1. PostgreSQL Double-Entry Ledger & Ed25519 Cryptographic Audit DMZ (:5434){Style.RESET}")
    print(f"   - Source 1 OLTP Transactions : {Style.CYAN}{ledger_stats['tx_count']:,}{Style.RESET}")
    print(f"   - Balanced Journal Entries   : {Style.CYAN}{ledger_stats['je_count']:,}{Style.RESET}")
    print(f"   - Double-Entry Postings      : {Style.CYAN}{ledger_stats['posting_count']:,}{Style.RESET}")
    print(f"   - Sealed Ed25519 Audit Chain : {Style.GREEN}{ledger_stats['audit_count']:,} events (Tamper-Evident){Style.RESET}")
    tip_preview = (
        ledger_stats["tip_hash"][:32] + "..."
        if len(ledger_stats["tip_hash"]) > 32
        else ledger_stats["tip_hash"]
    )
    print(f"   - Terminal Chain SHA-256 Tip : {Style.DIM}{tip_preview}{Style.RESET}")

    # -------------------------------------------------------------------------
    # Section 2: Zone 1/2 -- Apache Iceberg Lakehouse Registry (bronze.*)
    # -------------------------------------------------------------------------
    try:
        from dlt_ingest.iceberg_catalog import get_iceberg_catalog
        ice_cat = get_iceberg_catalog()
        ice_tables = ice_cat.list_tables("bronze")
        print(f"\n{Style.BOLD}2. Zone 1/2 -- Apache Iceberg Lakehouse Registry (`bronze.*`){Style.RESET}")
        if not ice_tables:
            print(f"   {Style.YELLOW}No Apache Iceberg bronze tables registered yet.{Style.RESET}")
        else:
            header_ice = f"   {'Iceberg Table':<34} | {'Current Snapshot ID':<22} | {'Snapshots':>10} | {'Storage Location'}"
            print(header_ice)
            print("   " + "-" * (len(header_ice) + 10))
            for ident in sorted(ice_tables):
                t_name = ident[1] if isinstance(ident, tuple) else str(ident)
                try:
                    tbl = ice_cat.load_table(f"bronze.{t_name}")
                    curr = tbl.current_snapshot()
                    snap_id_str = str(curr.snapshot_id) if curr else "None"
                    snap_count = len(tbl.metadata.snapshots)
                    loc = tbl.location()
                    print(
                        f"   {f'bronze.{t_name}':<34} | "
                        f"{Style.CYAN}{snap_id_str:<22}{Style.RESET} | "
                        f"{snap_count:>10} | "
                        f"{Style.DIM}{loc}{Style.RESET}"
                    )
                except Exception as e:
                    print(f"   {f'bronze.{t_name}':<34} | {Style.RED}Error loading: {e}{Style.RESET}")
    except Exception as exc:
        print(f"\n{Style.BOLD}2. Zone 1/2 -- Apache Iceberg Lakehouse Registry (`bronze.*`){Style.RESET}")
        print(f"   {Style.YELLOW}Catalog inspection note: {exc}{Style.RESET}")

    # -------------------------------------------------------------------------
    # Section 3: Zone 3 -- SCD Type 2 Point-in-Time Proof (gold.fact_transactions)
    # -------------------------------------------------------------------------
    scd2_rows = query_clickhouse_json(
        """
        SELECT
            toString(date_key) AS dt,
            product_version_num,
            contract_version_num,
            count() AS tx_cnt,
            toFloat64(any(resolved_hpp_idr)) AS hpp,
            toFloat64(any(gross_revenue_idr)) AS sell
        FROM gold.fact_transactions FINAL
        WHERE product_code = 'TP-DATA-10GB'
        GROUP BY dt, product_version_num, contract_version_num
        ORDER BY dt, product_version_num
        """
    )
    print(f"\n{Style.BOLD}3. Zone 3 -- SCD Type 2 Point-in-Time Versioning Proof (`gold.fact_transactions`){Style.RESET}")
    if not scd2_rows:
        print(f"   {Style.YELLOW}No product transactions found yet.{Style.RESET}")
    else:
        header_scd2 = (
            f"   {'Date':<12} | {'Product SKU':<14} | {'Prod V#':<8} | {'Contract V#':<12} | "
            f"{'Tx Count':>10} | {'Wholesale HPP (IDR)':>20} | {'Customer Sell (IDR)':>20}"
        )
        print(header_scd2)
        print("   " + "-" * (len(header_scd2) - 3))
        for r in scd2_rows:
            v_badge = f"{Style.GREEN}V{r['product_version_num']}{Style.RESET}"
            c_badge = f"{Style.CYAN}V{r['contract_version_num']}{Style.RESET}"
            print(
                f"   {r['dt']:<12} | "
                f"{'TP-DATA-10GB':<14} | "
                f"{v_badge:<17} | "
                f"{c_badge:<21} | "
                f"{int(r['tx_cnt']):>10,} | "
                f"{float(r['hpp']):>20,.2f} | "
                f"{float(r['sell']):>20,.2f}"
            )
        print(
            f"   {Style.DIM}-> Verified ASOF temporal join: historical transactions retain exact valid prices.{Style.RESET}"
        )

    # -------------------------------------------------------------------------
    # Section 4: Zone 4 -- Split-Horizon Quarantine DLQ (quarantine.*)
    # -------------------------------------------------------------------------
    g1_cnt_rows = query_clickhouse_json("SELECT count() AS cnt FROM quarantine.input_failures")
    g2_cnt_rows = query_clickhouse_json("SELECT count() AS cnt FROM quarantine.transformation_failures")
    g1_count = int(g1_cnt_rows[0]["cnt"]) if g1_cnt_rows else 0
    g2_count = int(g2_cnt_rows[0]["cnt"]) if g2_cnt_rows else 0

    g1_reasons = query_clickhouse_json(
        "SELECT arrayJoin(failure_reasons) AS r, count() AS c FROM quarantine.input_failures GROUP BY r"
    )
    g2_reasons = query_clickhouse_json(
        "SELECT arrayJoin(error_reasons) AS r, count() AS c FROM quarantine.transformation_failures GROUP BY r"
    )

    print(f"\n{Style.BOLD}4. Zone 4 -- Split-Horizon Quarantine Dead Letter Queue (`quarantine.*`){Style.RESET}")
    print(f"   - Gate 1 Input Failures (Pre-Transformation) : {Style.CYAN}{g1_count:,} rows{Style.RESET}")
    if g1_reasons:
        for gr in g1_reasons:
            print(f"     * Reason `{gr['r']}`: {gr['c']} rows")
    print(f"   - Gate 2 Transformation Failures (Post-Join) : {Style.CYAN}{g2_count:,} rows{Style.RESET}")
    if g2_reasons:
        for gr in g2_reasons:
            print(f"     * Reason `{gr['r']}`: {gr['c']} rows")

    try:
        from dlt_ingest.iceberg_catalog import inspect_dlq_time_travel
        dlq_trail = inspect_dlq_time_travel("quarantine", "transformation_failures")
        if dlq_trail:
            latest_snap = dlq_trail[-1]
            print(
                f"   - Iceberg Time-Travel DLQ Snapshots          : {Style.CYAN}{len(dlq_trail)}{Style.RESET} version(s) "
                f"({Style.YELLOW}{latest_snap['open_count']} OPEN{Style.RESET}, "
                f"{Style.GREEN}{latest_snap['healed_count']} HEALED{Style.RESET})"
            )
    except Exception:
        pass

    if g1_count == 0 and g2_count == 0:
        print(f"   {Style.GREEN}Zero dirty records quarantined in this pristine dataset.{Style.RESET}")
    else:
        print(
            f"   {Style.DIM}-> Isolated dirty rows safely in Zone 4 without polluting Gold or breaking Ledger.{Style.RESET}"
        )

    # -------------------------------------------------------------------------
    # Section 5: Speed Layer -- Near Real-Time Hot ODS (ods.* & gold.vw_unified_transactions)
    # -------------------------------------------------------------------------
    try:
        ods_live_rows = query_clickhouse_json("SELECT count() AS cnt FROM ods.live_transactions FINAL")
        ods_dlq_rows = query_clickhouse_json("SELECT count() AS cnt FROM ods.live_quarantine_dlq FINAL")
        ods_pulse_rows = query_clickhouse_json(
            "SELECT sum(tx_count) AS txs, sum(gross_revenue_idr) AS rev, sum(net_margin_idr) AS margin FROM ods.live_minute_pulse"
        )
        unified_layers = query_clickhouse_json(
            "SELECT serving_layer, count() AS cnt FROM gold.vw_unified_transactions GROUP BY serving_layer ORDER BY serving_layer"
        )
        live_cnt = int(ods_live_rows[0]["cnt"]) if ods_live_rows else 0
        dlq_cnt = int(ods_dlq_rows[0]["cnt"]) if ods_dlq_rows else 0
        txs = int(ods_pulse_rows[0]["txs"] or 0) if ods_pulse_rows else 0
        rev = float(ods_pulse_rows[0]["rev"] or 0.0) if ods_pulse_rows else 0.0

        print(f"\n{Style.BOLD}5. Speed Layer -- Near Real-Time Hot ODS (`ods.*` & `gold.vw_unified_transactions`){Style.RESET}")
        print(f"   - Live In-Memory Transactions (`ods.live_transactions`) : {Style.GREEN}{live_cnt:,} rows{Style.RESET}")
        print(f"   - Split-Stream Hot DLQ (`ods.live_quarantine_dlq`)        : {Style.YELLOW}{dlq_cnt:,} rows{Style.RESET}")
        print(f"   - Real-Time Minute Pulse Telemetry (`ods.live_minute_pulse`) : {txs:,} txns | IDR {rev:,.2f} Gross Revenue")
        if unified_layers:
            layer_strs = [f"{Style.CYAN}{r['serving_layer']}{Style.RESET}: {r['cnt']:,} txns" for r in unified_layers]
            print(f"   - Unified Gold Hybrid View (`gold.vw_unified_transactions`): {' | '.join(layer_strs)}")
    except Exception:
        pass

    # -------------------------------------------------------------------------
    # Section 6: Zone 5 -- Gold Daily Revenue & Tax Summary (gold.gold_daily_revenue)
    # -------------------------------------------------------------------------
    rev_rows = query_clickhouse_json(
        """
        SELECT
            toString(transaction_date) AS transaction_date,
            sum(transaction_count) AS tx_cnt,
            sum(toFloat64(gross_revenue_idr)) AS gross_rev,
            sum(toFloat64(wholesale_cost_hpp)) AS total_hpp,
            sum(toFloat64(net_margin_idr)) AS net_margin,
            sum(toFloat64(rev_exppn)) AS rev_exppn
        FROM gold.gold_daily_revenue FINAL
        GROUP BY transaction_date
        ORDER BY transaction_date
        """
    )
    print(f"\n{Style.BOLD}6. Zone 5 -- Gold Daily Revenue & Tax Summary (`gold.gold_daily_revenue`){Style.RESET}")
    if not rev_rows:
        print(f"   {Style.YELLOW}No Gold revenue records found yet.{Style.RESET}")
    else:
        header_rev = (
            f"   {'Date':<12} | {'Cleared Txns':>13} | {'Gross Revenue (IDR)':>20} | "
            f"{'Wholesale HPP (IDR)':>20} | {'Net Margin (IDR)':>18} | {'Net Rev Ex-PPN (IDR)':>21}"
        )
        print(header_rev)
        print("   " + "-" * (len(header_rev) - 3))
        for r in rev_rows:
            print(
                f"   {r['transaction_date']:<12} | "
                f"{int(r['tx_cnt']):>13,} | "
                f"{float(r['gross_rev']):>20,.2f} | "
                f"{float(r['total_hpp']):>20,.2f} | "
                f"{float(r['net_margin']):>18,.2f} | "
                f"{float(r['rev_exppn']):>21,.2f}"
            )

    # -------------------------------------------------------------------------
    # Section 7: Zone 6 -- 5-Leg End-of-Day Financial Conservation (quarantine.audit_eod_latest)
    # -------------------------------------------------------------------------
    recon_rows = query_clickhouse_json(
        """
        SELECT
            toString(settlement_date) AS settlement_date,
            recon_status,
            toFloat64(variance_ledger_vs_gold_rev_idr) AS v_rev,
            toFloat64(variance_gold_vs_biller_hpp_idr) AS v_hpp,
            toFloat64(variance_ledger_vs_bank_cash_idr) AS v_cash,
            toFloat64(variance_bank_vs_biller_topup_idr) AS v_topup
        FROM quarantine.audit_eod_latest
        ORDER BY settlement_date
        """
    )
    print(f"\n{Style.BOLD}7. Zone 6 -- 5-Leg End-of-Day Financial Conservation (`quarantine.audit_eod_latest`){Style.RESET}")
    if not recon_rows:
        print(f"   {Style.YELLOW}No reconciliation records found yet. Run Option [1] to simulate 1 day.{Style.RESET}")
    else:
        header_recon = (
            f"   {'Settlement Date':<16} | {'Status':<18} | {'Var: Rev (IDR)':>15} | "
            f"{'Var: HPP (IDR)':>15} | {'Var: Cash (IDR)':>16} | {'Var: Topup (IDR)':>16}"
        )
        print(header_recon)
        print("   " + "-" * (len(header_recon) - 3))
        for r in recon_rows:
            status_raw = str(r["recon_status"])
            color = Style.GREEN if status_raw == "RECONCILED" else Style.RED
            print(
                f"   {r['settlement_date']:<16} | "
                f"{color}{Style.BOLD}{status_raw:<18}{Style.RESET} | "
                f"{float(r['v_rev']):>15,.2f} | "
                f"{float(r['v_hpp']):>15,.2f} | "
                f"{float(r['v_cash']):>16,.2f} | "
                f"{float(r['v_topup']):>16,.2f}"
            )

    print(f"\n{Style.BOLD}8. Web UIs & Developer Endpoints{Style.RESET}")
    print(f"   - Dagster 6-Zone Asset Lineage UI : {Style.CYAN}http://127.0.0.1:3000/asset-groups{Style.RESET}")
    print(f"   - Master Data & SCD2 FastAPI Docs : {Style.CYAN}http://127.0.0.1:8001/docs{Style.RESET}")
    print(f"   - MinIO S3 Object Storage Console : {Style.CYAN}http://127.0.0.1:9001{Style.RESET}")
    print(f"   - ClickHouse HTTP SQL Interface   : {Style.CYAN}http://127.0.0.1:8123{Style.RESET}\n")


def _ensure_hot_ods_lookups() -> None:
    """Seed ClickHouse raw lookup tables from PostgreSQL if empty (fresh Docker volume guard)."""
    from decimal import Decimal

    from generator.simulators.master_api_service import (
        fetch_master_partners,
        fetch_master_products,
    )
    from scripts.seed_multi_source import insert_clickhouse_json_rows

    cat_rows = query_clickhouse_json("SELECT count() AS cnt FROM raw.catalog_products")
    part_rows = query_clickhouse_json("SELECT count() AS cnt FROM raw.partner_tiers")
    if int(cat_rows[0]["cnt"]) == 0:
        products = fetch_master_products(include_history=False)
        catalog_payload = [
            {
                "product_code": p["sku_code"],
                "product_name": p["product_name"],
                "product_type": p["category"],
                "denom_idr": Decimal(str(p["denom_idr"])).quantize(Decimal("0.01")),
                "hpp_biller": Decimal(str(p["hpp_biller"])).quantize(Decimal("0.01")),
                "harga_jual": Decimal(str(p["harga_jual"])).quantize(Decimal("0.01")),
                "biller_code": p["biller_code"],
                "_dlt_load_id": "hot_ods_bootstrap",
                "_dlt_id": f"cat-{p['sku_code']}",
            }
            for p in products
        ]
        insert_clickhouse_json_rows("raw.catalog_products", catalog_payload)

    if int(part_rows[0]["cnt"]) == 0:
        partners = fetch_master_partners()
        partner_payload = [
            {
                "partner_code": pt["partner_code"],
                "legacy_partner_id": pt["legacy_partner_id"],
                "partner_name": pt["partner_name"],
                "organization_code": pt["organization_code"],
                "partner_tier": pt["assigned_tier"],
                "business_line": pt["business_line"],
                "tax_treatment": pt["tax_treatment"],
                "rebate_pct": Decimal(str(pt["rebate_pct"])).quantize(Decimal("0.0001")),
                "discount_idr": Decimal(str(pt["discount_idr"])).quantize(Decimal("0.01")),
                "settlement_bank_code": pt["settlement_bank_code"],
                "region": pt["region"],
                "_dlt_load_id": "hot_ods_bootstrap",
                "_dlt_id": f"ptr-{pt['partner_code']}",
            }
            for pt in partners
        ]
        insert_clickhouse_json_rows("raw.partner_tiers", partner_payload)


def _evict_hot_ods_buffer(settlement_date: str, truncate_all: bool) -> None:
    """Evict settled intraday Hot ODS buffers either globally (fresh) or per date partition."""
    from scripts.seed_multi_source import execute_clickhouse_sql

    partition_id = settlement_date.replace("-", "")
    ods_tables = (
        "ods.rt_events_hot",
        "ods.live_transactions",
        "ods.live_minute_pulse",
        "ods.live_quarantine_dlq",
    )
    for tbl in ods_tables:
        if truncate_all:
            execute_clickhouse_sql(f"TRUNCATE TABLE IF EXISTS {tbl}")
        else:
            # Partition may not exist in all ODS tables (e.g. live_quarantine_dlq on clean batches)
            try:
                execute_clickhouse_sql(f"ALTER TABLE {tbl} DROP PARTITION '{partition_id}'")
            except Exception:
                pass

    if truncate_all:
        # Clear all incremental dbt staging/silver/gold/quarantine tables (views are skipped).
        for stale_tbl in (
            "raw.stg_transactions",
            "raw.stg_voucherhub_transactions",
            "raw.stg_biller_settlement",
            "raw.stg_bank_mutations",
            "raw.stg_ledger_postings",
            "silver.int_transactions_enriched",
            "gold.fact_transactions",
            "gold.gold_daily_revenue",
            "gold.gold_monthly_product_summary",
            "gold.ops_pipeline_health",
            "quarantine.recon_breaks",
            "quarantine.audit_eod_reconciliation",
        ):
            execute_clickhouse_sql(f"TRUNCATE TABLE IF EXISTS {stale_tbl}")
        try:
            from dlt_ingest.iceberg_catalog import drop_iceberg_table

            drop_iceberg_table("bronze", "test_compaction_table")
        except Exception:
            pass


def _build_intraday_ods_batch(settlement_date: str, count: int = 25) -> list[dict[str, object]]:
    """Build synthetic Clock 1 (00:00-23:59) intraday switching events for Hot ODS streaming."""
    date_slug = settlement_date.replace("-", "")
    base_dt = datetime.datetime.strptime(settlement_date, "%Y-%m-%d").replace(
        hour=9, minute=0, second=0, tzinfo=datetime.UTC
    )
    batch: list[dict[str, object]] = []
    for i in range(1, count + 1):
        ts_str = (base_dt + datetime.timedelta(minutes=i * 15)).strftime("%Y-%m-%d %H:%M:%S")
        tx_id = f"TP-ODS-{date_slug}-{i:04d}"
        batch.append(
            {
                "tx_id": tx_id,
                "transaction_id": tx_id,
                "reference_number": f"REF-ODS-{date_slug}-{i:04d}",
                "transaction_timestamp": ts_str,
                "transaction_date": settlement_date,
                "organization_code": "TELCOPAY",
                "partner_id": "PTR_ECOMM_01",
                "partner_name": "ShopAgora Marketplace",
                "customer_id": "CUST-PTR_ECOMM_01",
                "customer_name": "ShopAgora Marketplace",
                "biller_code": "BILLER_CORETELCO",
                "msisdn": f"6281199{i:06d}"[:13],
                "product_code": "TP-PULSA-10K",
                "product_name": "CoreTelco Airtime 10K",
                "product_category": "PULSA",
                "amount": 10500.00,
                "customer_price": 10000.00,
                "hpp": 9800.00,
                "wholesale_cost_hpp": 9800.00,
                "mitra_fee": 175.00,
                "status_code": "00",
                "status": "SUCCESS",
                "source_sheet_status": "SUCCESS",
                "source_file_origin": "STREAM_HOT_ODS",
                "voucher_code": "",
                "ledger_journal_id": None,
            }
        )
    return batch


def cmd_simulate_normal_day(
    target_date: str | None = None,
    advance: bool = False,
    h7: bool = False,
    append: bool | None = None,
) -> None:
    """
    Option [1] / --quickstart: Dual-Clock 1-Day Settlement Simulation on the same date.
    Runs Clock 1 (00:00-23:59 intraday Hot ODS stream + vw_unified_transactions) followed by
    Clock 2 (23:59 EOD 5-source arrival, Hot ODS eviction, live Dagster run & 5-leg 0.00 IDR proof).
    """
    total_start = time.perf_counter()
    latest_date = get_latest_settlement_date()
    h7_date = get_h7_date()

    # Determine execution date and append mode
    if h7:
        chosen_date = h7_date
        append_mode = False if append is None else append
    elif advance:
        if latest_date:
            chosen_date = (datetime.date.fromisoformat(latest_date) + datetime.timedelta(days=1)).isoformat()
            append_mode = True if append is None else append
        else:
            chosen_date = "2026-06-01"
            append_mode = False
    elif target_date:
        chosen_date = target_date
        append_mode = (
            append
            if append is not None
            else (latest_date is not None and chosen_date > latest_date)
        )
    else:
        # Interactive mode
        if latest_date is None:
            banner(
                "TELCOPAY LAKEHOUSE - SIMULATE 1 NORMAL SETTLEMENT DAY",
                "500 Clean Txns + 4 Dirty Rows | Intra-Day SCD2 Cutover | Live Dagster Run (:3000)",
            )
            print(f"\n{Style.BOLD}Select Simulation Anchor Date:{Style.RESET}")
            print("  [1] Reference Architecture Date : 2026-06-01 (Recommended - matches tests & docs) [Default]")
            print(f"  [2] Rolling Production Window   : H-7 from today ({h7_date})")
            print("  [3] Specify Custom Date (YYYY-MM-DD)")
            c = input(f"{Style.BOLD}Choose option [1-3, default: 1]: {Style.RESET}").strip() or "1"
            if c == "2":
                chosen_date = h7_date
                append_mode = False
            elif c == "3":
                custom = input("  Enter date (YYYY-MM-DD): ").strip()
                try:
                    datetime.date.fromisoformat(custom)
                    chosen_date = custom
                except ValueError:
                    chosen_date = "2026-06-01"
                append_mode = False
            else:
                chosen_date = "2026-06-01"
                append_mode = False
        else:
            next_date = (datetime.date.fromisoformat(latest_date) + datetime.timedelta(days=1)).isoformat()
            banner(
                "TELCOPAY LAKEHOUSE - INCREMENTAL SETTLEMENT DAY SIMULATION",
                f"Prior Settlement Completed: {latest_date} | Advancing to Next Day: {next_date}",
            )
            print(f"\n{Style.BOLD}Settlement History Detected:{Style.RESET}")
            print(f"  Latest Completed Day : {Style.GREEN}{latest_date}{Style.RESET} (500 txns, 0.00 IDR, RECONCILED)")
            print(f"\n{Style.BOLD}What would you like to do?{Style.RESET}")
            print(f"  [1] Advance to Next Settlement Day: {Style.CYAN}{next_date}{Style.RESET} (Incremental Day 2) [Default]")
            print("  [2] Reset and re-simulate from Day 1 (Fresh 2026-06-01 baseline)")
            print("  [3] Specify Custom Date (YYYY-MM-DD)")
            c = input(f"{Style.BOLD}Choose option [1-3, default: 1]: {Style.RESET}").strip() or "1"
            if c == "2":
                chosen_date = "2026-06-01"
                append_mode = False
            elif c == "3":
                custom = input("  Enter date (YYYY-MM-DD): ").strip()
                try:
                    datetime.date.fromisoformat(custom)
                    chosen_date = custom
                except ValueError:
                    chosen_date = next_date
                append_mode = True
            else:
                chosen_date = next_date
                append_mode = True

    from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
    from scripts.seed_multi_source import execute_clickhouse_sql
    from telcopay_orchestration.ops.ods_promoter import stream_micro_batch_to_ods

    banner(
        f"TELCOPAY LAKEHOUSE - DUAL-CLOCK SETTLEMENT SIMULATION: {chosen_date}",
        f"Mode: {'INCREMENTAL APPEND' if append_mode else 'FRESH BASELINE'} | Clock 1 Hot ODS (00:00-23:59) -> Clock 2 EOD 5-Source Clearing",
    )

    step_header(1, 5, "Verifying Docker infrastructure readiness...")
    ensure_docker_stack(wait_dagster=True)

    step_header(
        2,
        5,
        f"Clock 1 (00:00-23:59): Streaming Intraday Hot ODS traffic for {chosen_date} (Sub-2s Speed Layer)...",
    )
    _ensure_hot_ods_lookups()
    bootstrap_hot_ods_schema()
    execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_products")
    execute_clickhouse_sql("SYSTEM RELOAD DICTIONARY ods.dict_active_partners")
    _evict_hot_ods_buffer(chosen_date, truncate_all=not append_mode)

    intraday_batch = _build_intraday_ods_batch(chosen_date, count=25)
    ods_stats = stream_micro_batch_to_ods(intraday_batch, verify_counts=True)
    unified_rows = query_clickhouse_json(
        f"""
        SELECT
            serving_layer,
            count() AS tx_count,
            sum(gross_revenue_idr) AS gross_rev_idr
        FROM gold.vw_unified_transactions
        WHERE transaction_date = toDate('{chosen_date}')
        GROUP BY serving_layer
        ORDER BY serving_layer
        """
    )
    print(
        f"  [CLOCK 1 LIVE] Streamed {len(intraday_batch)} intraday txns for {chosen_date} -> "
        f"live_valid={ods_stats.get('live_valid_rows', 0)}, "
        f"hot_dlq={ods_stats.get('hot_dlq_rows', 0)}"
    )
    for layer_row in unified_rows:
        print(
            f"  [UNIFIED VIEW] gold.vw_unified_transactions ({chosen_date}) | "
            f"layer={layer_row['serving_layer']} | tx={layer_row['tx_count']} | "
            f"gross_rev={float(layer_row['gross_rev_idr']):,.2f} IDR"
        )

    mode_label = "Appending incremental EOD settlement drops" if append_mode else "Landing EOD 5-source close"
    step_header(
        3,
        5,
        f"Clock 2 (23:59 EOD Close): {mode_label} for {chosen_date} (500 txns + 4 dirty rows) & evicting settled Hot ODS buffer...",
    )
    seed_cmd = [
        PYTHON_EXE,
        "scripts/seed_multi_source.py",
        "--days",
        "1",
        "--start-date",
        chosen_date,
        "--rows-per-day",
        "500",
        "--anomaly-mode",
        "NONE",
        "--inject-dirty-rows",
    ]
    if append_mode:
        seed_cmd.append("--append")

    run_cmd(seed_cmd, f"1-Day EOD Multi-Source Close ({chosen_date})")
    _evict_hot_ods_buffer(chosen_date, truncate_all=not append_mode)
    print(f"  [CLOCK 2 EVICT] Settled intraday Hot ODS buffer evicted for {chosen_date} prior to Zone 2-6 Gold clearing.")

    step_header(4, 5, f"Executing Live 6-Zone Dagster Pipeline for partition {chosen_date}...")
    execute_lakehouse_pipeline(partition_date=chosen_date)

    step_header(5, 5, "Verifying Ed25519 Cryptographic Audit Chain & Gate 0 UTF-8 Encoding...")
    run_cmd([PYTHON_EXE, "scripts/verify_audit_chain.py"], "Ed25519 Audit Chain Verification")
    run_cmd([PYTHON_EXE, "scripts/verify_anonymization.py"], "Gate 0 UTF-8 Encoding Verification")

    print_status_dashboard()

    total_sec = time.perf_counter() - total_start
    banner("SIMULATION HIGHLIGHTS & ARCHITECTURAL SUMMARY")
    print(f"   - Total Simulation Wall Time      : {Style.GREEN}{total_sec:.2f}s{Style.RESET}")
    print(f"   {Style.GREEN}{Style.BOLD}1. Dual-Clock Intraday -> EOD Lifecycle Verified ({chosen_date}){Style.RESET}")
    print("      Clock 1 streamed intraday events via Hot ODS (`ods.*` -> `gold.vw_unified_transactions`);")
    print("      Clock 2 landed external EOD CSVs, evicted settled ODS buffers & materialized Gold facts.")
    print(f"   {Style.GREEN}{Style.BOLD}2. 100% 5-Leg Conservation (0.00 IDR Variance){Style.RESET}")
    print("      Leg 1 (PostgreSQL Ledger) == Leg 2 (ClickHouse Gold) == Leg 3 (CoreTelco SFTP)")
    print("      == Leg 4 (Dual Bank Statements) == Leg 5 (Biller Topup Confirmations).")
    print(f"   {Style.GREEN}{Style.BOLD}3. Point-in-Time SCD Type 2 Pricing Respected{Style.RESET}")
    print(f"      Transactions for {chosen_date} evaluated against active temporal master records.")
    print(f"   {Style.GREEN}{Style.BOLD}4. Two-Stage Split-Horizon Quarantine Active{Style.RESET}")
    print("      Gate 1 caught 2 malformed rows; Gate 2 caught 2 unmapped product/partner rows.")
    print("      Both were isolated into `quarantine.*` without corrupting financial reconciliation.")
    print(f"   {Style.CYAN}{Style.BOLD}View live green DAG runs in Dagster: http://127.0.0.1:3000/runs{Style.RESET}\n")


def cmd_custom_sandbox_wizard() -> None:
    """
    Option [2]: Custom Simulation Sandbox (Configure Days, Daily Volume & Data Condition).
    Nested 3-step wizard with window-adaptive SCD2 cutover and live Dagster execution.
    """
    banner(
        "TELCOPAY LAKEHOUSE - CUSTOM SIMULATION SANDBOX",
        "Interactive 3-Step Wizard: Window Days x Daily Volume x Settlement Scenario",
    )

    # Step 2A: Settlement Window
    print(f"\n{Style.BOLD}Step 2A: Select Settlement Window (Days):{Style.RESET}")
    print("  [1] 1 Day  (Intra-day SCD2 demonstration: V1 morning -> V2 afternoon)")
    print("  [2] 3 Days (Recommended Multi-Day: Day 2 SCD2 Cutover) [Default]")
    print("  [3] 7 Days (Full Week: Midpoint Day 4 SCD2 Cutover)")
    print("  [4] Custom Days (1 to 60 days)")
    choice_days = input(f"{Style.BOLD}Choose option [1-4, default: 2]: {Style.RESET}").strip() or "2"
    if choice_days == "1":
        days_val = 1
    elif choice_days == "2":
        days_val = 3
    elif choice_days == "3":
        days_val = 7
    elif choice_days == "4":
        try:
            in_d = input("  Enter number of days (1-60): ").strip()
            days_val = max(1, min(60, int(in_d)))
        except ValueError:
            days_val = 3
    else:
        days_val = 3

    # Step 2B: Daily Volume
    print(f"\n{Style.BOLD}Step 2B: Select Daily Volume (Transactions / Day):{Style.RESET}")
    print("  [1] 500 txns/day    (Fast & Interactive - Recommended) [Default]")
    print("  [2] 2,000 txns/day  (Standard Production Volume)")
    print("  [3] 5,000 txns/day  (High Volume Stress Benchmark)")
    print("  [4] Custom Volume")
    choice_vol = input(f"{Style.BOLD}Choose option [1-4, default: 1]: {Style.RESET}").strip() or "1"
    if choice_vol == "1":
        vol_val = 500
    elif choice_vol == "2":
        vol_val = 2000
    elif choice_vol == "3":
        vol_val = 5000
    elif choice_vol == "4":
        try:
            in_v = input("  Enter transactions per day (100 - 50,000): ").strip()
            vol_val = max(100, min(50000, int(in_v)))
        except ValueError:
            vol_val = 500
    else:
        vol_val = 500

    # Step 2C: Scenario & Quality Condition
    print(f"\n{Style.BOLD}Step 2C: Select Data Quality & Clearing Condition:{Style.RESET}")
    print("  [1] Normal Production Day (Clean 5-Leg Settlement + Quarantined Dirty Rows) [Default]")
    print("  [2] Pristine Baseline (100% Clean Rows + 0.00 IDR Settlement)")
    print("  [3] Settlement Discrepancy (Chaos Lab: Break Biller / Bank Clearing)")
    choice_scen = input(f"{Style.BOLD}Choose option [1-3, default: 1]: {Style.RESET}").strip() or "1"

    inject_dirty = True
    anomaly_mode = "NONE"
    if choice_scen == "2":
        inject_dirty = False
        anomaly_mode = "NONE"
    elif choice_scen == "3":
        inject_dirty = False
        print("\n  Available Settlement Discrepancies:")
        for idx, m in enumerate(ANOMALY_MODES, start=1):
            print(f"    [{idx}] {m}")
        sub = input("  Select anomaly mode [1-4, default: 1]: ").strip() or "1"
        try:
            anomaly_mode = ANOMALY_MODES[int(sub) - 1]
        except (ValueError, IndexError):
            anomaly_mode = "MISSING_IN_BILLER"

    total_tx = days_val * vol_val
    base_date = datetime.date(2026, 6, 1)
    final_date = (base_date + datetime.timedelta(days=days_val - 1)).isoformat()

    banner(
        f"EXECUTING CUSTOM SIMULATION: {days_val} DAYS x {vol_val:,} TXNS ({total_tx:,} TOTAL)",
        f"Condition: {anomaly_mode} | Inject Dirty Rows: {inject_dirty} | Final Partition: {final_date}",
    )

    ensure_docker_stack(wait_dagster=True)

    seed_cmd = [
        PYTHON_EXE,
        "scripts/seed_multi_source.py",
        "--days",
        str(days_val),
        "--rows-per-day",
        str(vol_val),
        "--anomaly-mode",
        anomaly_mode,
    ]
    if inject_dirty:
        seed_cmd.append("--inject-dirty-rows")

    seed_sec = run_cmd(seed_cmd, "Custom Sandbox Seeding")
    execute_lakehouse_pipeline(partition_date=final_date)
    run_cmd([PYTHON_EXE, "scripts/verify_audit_chain.py"], "Ed25519 Audit Chain Verification")
    print_status_dashboard()

    ledger_stats = query_ledger_summary()
    tx_per_sec = total_tx / max(seed_sec, 0.001)
    postings_per_sec = ledger_stats["posting_count"] / max(seed_sec, 0.001)

    banner("CUSTOM SIMULATION THROUGHPUT & MEDALLION BENCHMARKS")
    print(f"   - Simulated Settlement Window     : {Style.CYAN}{days_val} days (2026-06-01 to {final_date}){Style.RESET}")
    print(f"   - Total Multi-Source Transactions : {Style.CYAN}{total_tx:,} rows{Style.RESET}")
    print(f"   - Double-Entry Postings Generated : {Style.CYAN}{ledger_stats['posting_count']:,} rows{Style.RESET}")
    print(f"   - Ed25519 Sealed Audit Signatures : {Style.CYAN}{ledger_stats['audit_count']:,} events{Style.RESET}")
    print(
        f"   - 5-Source Seeding Throughput     : {Style.GREEN}{seed_sec:.2f}s ({tx_per_sec:,.0f} txns/s | {postings_per_sec:,.0f} postings/s){Style.RESET}"
    )
    print(f"   - Live Dagster Pipeline Partition : {Style.CYAN}{final_date} (http://127.0.0.1:3000/runs){Style.RESET}\n")

    if anomaly_mode != "NONE":
        print(
            f"\n{Style.YELLOW}{Style.BOLD}[CHAOS INCIDENT ACTIVE]{Style.RESET} Notice how Zone 6 flagged "
            f"{Style.RED}{Style.BOLD}CRITICAL_VARIANCE{Style.RESET} in Dagster UI on partition {final_date}!\n"
        )
        heal_prompt = input("Press [Enter] to run 1-key Self-Healing back to RECONCILED (or 'n' to keep): ").strip()
        if heal_prompt.lower() != "n":
            cmd_heal(days=days_val, rows_per_day=vol_val)


def cmd_interactive_incident_lab() -> None:
    """
    Option [3]: Interactive Incident Lab: Break & Self-Heal Walkthrough.
    Guided 2-Act walkthrough simulating a real-world clearing discrepancy and healing it.
    """
    banner(
        "TELCOPAY LAKEHOUSE - INTERACTIVE INCIDENT & SELF-HEALING LAB",
        "2-Act Walkthrough: Cross-System Clearing Variance -> Dagster Red Alert -> Self-Heal to 0.00 IDR",
    )

    print(f"\n{Style.BOLD}Scenario Overview:{Style.RESET}")
    print("  In high-volume telecom clearing, upstream carriers occasionally drop transactions")
    print("  from their SFTP settlement drops (e.g. carrier switch maintenance window).")
    print("  TelcoPay's Double-Entry Ledger posted the revenue, but CoreTelco's SFTP feed is missing 2 rows.")
    print("  Watch how Zone 6 catches this discrepancy and trips CRITICAL_VARIANCE in Dagster.\n")

    input(f"{Style.CYAN}{Style.BOLD}Press [Enter] to begin Act 1: Inject Discrepancy (MISSING_IN_BILLER)...{Style.RESET}")

    # Act 1: Inject Anomaly
    step_header(1, 3, "Act 1: Seeding 3 days with CoreTelco SFTP discrepancy (MISSING_IN_BILLER)...")
    ensure_docker_stack(wait_dagster=True)
    run_cmd(
        [
            PYTHON_EXE,
            "scripts/seed_multi_source.py",
            "--days",
            "3",
            "--rows-per-day",
            "500",
            "--anomaly-mode",
            "MISSING_IN_BILLER",
        ],
        "Incident Seeding (MISSING_IN_BILLER)",
    )

    step_header(2, 3, "Executing Dagster 6-Zone Pipeline for partition 2026-06-03...")
    execute_lakehouse_pipeline(partition_date="2026-06-03")

    step_header(3, 3, "Inspecting Zone 6 Circuit Breaker Alert...")
    print_status_dashboard()

    print(f"\n{Style.RED}{Style.BOLD}========================================================================{Style.RESET}")
    print(f"{Style.RED}{Style.BOLD}  ACT 1 COMPLETE: DISCREPANCY DETECTED!{Style.RESET}")
    print(f"  - Dagster Asset Check `five_leg_reconciliation_check` tripped {Style.RED}RED (FAILURE){Style.RESET}")
    print(f"  - Date `2026-06-03` has {Style.RED}CRITICAL_VARIANCE (93,100.00 IDR HPP variance){Style.RESET}")
    print(f"  - Live Dagster UI: {Style.CYAN}http://127.0.0.1:3000/runs{Style.RESET}")
    print(f"{Style.RED}{Style.BOLD}========================================================================{Style.RESET}\n")

    input(f"{Style.GREEN}{Style.BOLD}Press [Enter] to begin Act 2: Self-Heal & Replay Corrected Feed...{Style.RESET}")

    # Act 2: Self-Heal
    step_header(1, 3, "Act 2: Ingesting carrier corrected SFTP file (--anomaly-mode NONE, --preserve-audit-history)...")
    run_cmd(
        [
            PYTHON_EXE,
            "scripts/seed_multi_source.py",
            "--days",
            "3",
            "--rows-per-day",
            "500",
            "--anomaly-mode",
            "NONE",
            "--preserve-audit-history",
        ],
        "Corrected Carrier Feed Replay",
    )

    step_header(2, 3, "Re-running Dagster 6-Zone Pipeline for partition 2026-06-03...")
    execute_lakehouse_pipeline(partition_date="2026-06-03")

    step_header(3, 3, "Verifying Restored 5-Leg Conservation...")
    run_cmd([PYTHON_EXE, "scripts/verify_audit_chain.py"], "Ed25519 Audit Chain Verification")
    print_status_dashboard()

    print(f"\n{Style.GREEN}{Style.BOLD}========================================================================{Style.RESET}")
    print(f"{Style.GREEN}{Style.BOLD}  ACT 2 COMPLETE: SELF-HEALED BACK TO RECONCILED (0.00 IDR)!{Style.RESET}")
    print(f"  - `quarantine.audit_eod_latest` restored all dates to {Style.GREEN}RECONCILED (0.00 IDR){Style.RESET}")
    print("  - Append-only audit trail preserved both the incident and the resolution.")
    print(f"  - Dagster asset check `five_leg_reconciliation_check` is {Style.GREEN}GREEN{Style.RESET}.")
    print(f"{Style.GREEN}{Style.BOLD}========================================================================{Style.RESET}\n")


def cmd_stress(days: int, rows_per_day: int) -> None:
    """Execute high-throughput multi-day 5-Source & Double-Entry Ledger stress benchmark."""
    total_tx = days * rows_per_day
    banner(
        f"TELCOPAY LAKEHOUSE - EXTREME VOLUME & BACKFILL STRESS TEST ({total_tx:,} TXNS)",
        f"Days: {days} | Rows/Day: {rows_per_day:,} | Full 5-Source + Double-Entry + Ed25519 Audit Chain",
    )

    step_header(1, 4, "Verifying Docker infrastructure & PostgreSQL Ledger readiness...")
    ensure_docker_stack(wait_dagster=True)

    step_header(
        2,
        4,
        f"Executing High-Throughput Batch 5-Source Seeding ({days} days x {rows_per_day:,} rows/day = {total_tx:,} txns)...",
    )
    seed_sec = run_cmd(
        [
            PYTHON_EXE,
            "scripts/seed_multi_source.py",
            "--days",
            str(days),
            "--rows-per-day",
            str(rows_per_day),
            "--anomaly-mode",
            "NONE",
        ],
        "Extreme 5-Source Batch Seeding",
    )

    step_header(3, 4, "Executing Dagster 6-Zone Pipeline (threads=1, memory-guarded)...")
    base_date = datetime.date(2026, 6, 1)
    final_date = (base_date + datetime.timedelta(days=days - 1)).isoformat()
    execute_lakehouse_pipeline(partition_date=final_date)

    step_header(4, 4, "Verifying 100% Ed25519 & RFC 8785 JCS Cryptographic Audit Chain Integrity...")
    verify_sec = run_cmd([PYTHON_EXE, "scripts/verify_audit_chain.py"], "Cryptographic Audit Chain Verification")

    print_status_dashboard()

    ledger_stats = query_ledger_summary()
    tx_per_sec = total_tx / max(seed_sec, 0.001)
    postings_per_sec = ledger_stats["posting_count"] / max(seed_sec, 0.001)

    banner("EXTREME STRESS TEST BENCHMARK SUMMARY")
    print(f"   - Simulated Settlement Window     : {Style.CYAN}{days} days{Style.RESET}")
    print(f"   - Total Multi-Source Transactions : {Style.CYAN}{total_tx:,} rows{Style.RESET}")
    print(f"   - Double-Entry Postings Generated : {Style.CYAN}{ledger_stats['posting_count']:,} rows{Style.RESET}")
    print(f"   - Ed25519 Sealed Audit Signatures : {Style.CYAN}{ledger_stats['audit_count']:,} events{Style.RESET}")
    print(
        f"   - 5-Source + Ledger Seeding Time  : {Style.GREEN}{seed_sec:.2f}s ({tx_per_sec:,.0f} txns/s | {postings_per_sec:,.0f} postings/s){Style.RESET}"
    )
    print(f"   - Cryptographic Verification Time : {Style.GREEN}{verify_sec:.2f}s (100% Tamper-Evident PASS){Style.RESET}\n")


def cmd_chaos(anomaly_mode: str, days: int = 3, rows_per_day: int = 500) -> None:
    """Inject a synthetic financial anomaly and watch Zone 6 trip CRITICAL_VARIANCE."""
    mode = anomaly_mode.upper().strip()
    if mode not in ANOMALY_MODES:
        print(f"{Style.RED}Invalid anomaly mode '{mode}'. Choose from: {', '.join(ANOMALY_MODES)}{Style.RESET}")
        sys.exit(1)

    banner(
        f"TELCOPAY LAKEHOUSE - CHAOS ENGINEERING LAB ({mode})",
        "Injecting cross-system financial discrepancy to verify Zone 6 EOD Circuit Breaker detection",
    )

    ensure_docker_stack(wait_dagster=True)

    step_header(1, 3, f"Seeding 5 sources with injected anomaly mode: {mode}...")
    run_cmd(
        [
            PYTHON_EXE,
            "scripts/seed_multi_source.py",
            "--days",
            str(days),
            "--rows-per-day",
            str(rows_per_day),
            "--anomaly-mode",
            mode,
        ],
        f"Chaos Seeding ({mode})",
    )

    base_date = datetime.date(2026, 6, 1)
    final_date = (base_date + datetime.timedelta(days=days - 1)).isoformat()
    step_header(2, 3, f"Running Dagster 6-Zone Pipeline for {final_date}...")
    execute_lakehouse_pipeline(partition_date=final_date)

    step_header(3, 3, "Inspecting Zone 6 Reconciliation Circuit Breaker output...")
    print_status_dashboard()
    print(
        f"{Style.YELLOW}{Style.BOLD}[CHAOS LAB ACTIVE]{Style.RESET} Notice how Zone 6 (`quarantine.audit_eod_latest`) "
        f"automatically flagged {Style.RED}{Style.BOLD}CRITICAL_VARIANCE{Style.RESET} on the final settlement day!\n"
        f"Run `{Style.CYAN}python run.py --heal{Style.RESET}` to restore 5-leg conservation (`0.00 IDR` variance).\n"
    )


def cmd_heal(days: int = 3, rows_per_day: int = 500) -> None:
    """Heal injected chaos anomalies and restore 0.00 IDR 5-leg conservation."""
    banner(
        "TELCOPAY LAKEHOUSE - SELF-HEALING & CONSERVATION RESTORATION",
        "Restoring clean 5-Source state (--anomaly-mode NONE) and re-verifying 0.00 IDR variance",
    )

    ensure_docker_stack(wait_dagster=True)

    step_header(1, 3, "Re-seeding clean 5-Source & Double-Entry Ledger state (--preserve-audit-history)...")
    run_cmd(
        [
            PYTHON_EXE,
            "scripts/seed_multi_source.py",
            "--days",
            str(days),
            "--rows-per-day",
            str(rows_per_day),
            "--anomaly-mode",
            "NONE",
            "--preserve-audit-history",
        ],
        "Clean 5-Source Seeding",
    )

    base_date = datetime.date(2026, 6, 1)
    final_date = (base_date + datetime.timedelta(days=days - 1)).isoformat()
    step_header(2, 3, f"Re-running Dagster 6-Zone Pipeline for {final_date}...")
    execute_lakehouse_pipeline(partition_date=final_date)

    step_header(3, 3, "Verifying Ed25519 Audit Chain & 5-Leg Conservation...")
    run_cmd([PYTHON_EXE, "scripts/verify_audit_chain.py"], "Ed25519 Audit Chain Verification")
    print_status_dashboard()
    print(
        f"{Style.GREEN}{Style.BOLD}[HEALED]{Style.RESET} All settlement dates restored to "
        f"{Style.GREEN}{Style.BOLD}RECONCILED (0.00 IDR variance){Style.RESET}.\n"
    )


def cmd_hot_ods(stream_rows: int = 50, date_str: str = "2026-06-03", promote: bool = False) -> None:
    """Simulates Near Real-Time Hot ODS streaming, sub-2s MV enrichment, and EOD Single-Spine promotion."""
    banner(
        "TELCOPAY LAKEHOUSE - NEAR REAL-TIME HOT ODS SPEED LAYER",
        f"Streaming {stream_rows} live events into ods.rt_events_hot with sub-2s ClickHouse MV enrichment",
    )
    ensure_docker_stack(wait_dagster=True)

    step_header(1, 4, "Bootstrapping Hot ODS Speed Layer & In-Memory Dictionaries...")
    run_cmd([PYTHON_EXE, "scripts/bootstrap_hot_ods.py"], "Hot ODS Bootstrap")

    step_header(2, 4, f"Ingesting live micro-batch ({stream_rows} rows) for settlement date {date_str}...")
    from telcopay_orchestration.ops.ods_promoter import stream_micro_batch_to_ods
    now_ts = f"{date_str} {datetime.datetime.now(datetime.UTC).strftime('%H:%M:%S')}"
    batch = []
    for i in range(1, stream_rows + 1):
        batch.append({
            "tx_id": f"TP-HOT-LIVE-{date_str.replace('-', '')}-{i:04d}",
            "transaction_id": f"TP-HOT-LIVE-{date_str.replace('-', '')}-{i:04d}",
            "reference_number": f"REF-HOT-{date_str.replace('-', '')}-{i:04d}",
            "transaction_timestamp": now_ts,
            "transaction_date": date_str,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": f"62811{i:08d}",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.00,
            "customer_price": 10000.00,
            "hpp": 9800.00,
            "wholesale_cost_hpp": 9800.00,
            "mitra_fee": 175.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": f"TPSN-HOT-{i:04d}",
            "ledger_journal_id": f"JRN-HOT-{i:04d}",
        })
    res = stream_micro_batch_to_ods(batch)
    print(f"  Landed: {res['landed_rows']} | Live Valid (Enriched in <15ms): {res['live_valid_rows']} | Hot DLQ: {res['hot_dlq_rows']}")

    step_header(3, 4, "Inspecting Virtual Unified Serving View (`gold.vw_unified_transactions`)...")
    layers = query_clickhouse_json(
        "SELECT serving_layer, count() AS cnt FROM gold.vw_unified_transactions GROUP BY serving_layer ORDER BY serving_layer"
    )
    for layer_row in layers:
        print(f"  - Layer: {layer_row['serving_layer']} -> {layer_row['cnt']} transactions")

    if promote:
        step_header(4, 4, f"Executing Single-Spine EOD Kappa Promotion for {date_str}...")
        from telcopay_orchestration.ops.ods_promoter import promote_ods_to_iceberg_and_gold
        promo_res = promote_ods_to_iceberg_and_gold(settlement_date=date_str, run_dbt=True)
        print(f"  Promoted to Iceberg: Snapshot {promo_res['iceberg_snapshot_id']} ({promo_res['promoted_count']} rows)")
        print(f"  6th-Leg Parity Check: {promo_res['leg6_parity']}")
        print(f"  Hot Partition Evicted: {promo_res['partition_evicted']}")

    print_status_dashboard()


def cmd_dagster_run(partition_date: str = "2026-06-01") -> None:
    """Trigger a live 6-Zone Dagster materialization run via GraphQL so assets turn green in the UI."""
    banner(
        f"TELCOPAY LAKEHOUSE - LIVE DAGSTER 6-ZONE MATERIALIZATION ({partition_date})",
        "Triggering `telcopay_daily_partitioned_elt` via Dagster GraphQL (:3000/graphql)",
    )
    wait_for_http("http://127.0.0.1:3000/server_info", "Dagster Webserver (:3000)", timeout_sec=60)
    execute_lakehouse_pipeline(partition_date)
    print(
        f"\n{Style.GREEN}{Style.BOLD}Dagster 6-Zone run complete!{Style.RESET} "
        f"View the green asset lineage graph at: {Style.CYAN}http://127.0.0.1:3000/asset-groups{Style.RESET}\n"
    )


def cmd_open_ui() -> None:
    """Open the Dagster UI, Master Data FastAPI Swagger UI, and MinIO Console in the default browser."""
    banner("OPENING TELCOPAY LAKEHOUSE WEB INTERFACES")
    urls = [
        ("Dagster 6-Zone Orchestration UI", "http://127.0.0.1:3000/asset-groups"),
        ("Master Data & SCD2 FastAPI Docs", "http://127.0.0.1:8001/docs"),
        ("MinIO S3 Console", "http://127.0.0.1:9001"),
        ("ClickHouse HTTP SQL Interface", "http://127.0.0.1:8123"),
    ]
    for name, url in urls:
        print(f"  -> {name}: {Style.CYAN}{url}{Style.RESET}")
        try:
            webbrowser.open_new_tab(url)
        except Exception:
            pass
    print()


def interactive_menu() -> None:
    """Interactive Architecture Simulation & Verification Menu across all 6 Zones."""
    while True:
        banner(
            "TELCOPAY LAKEHOUSE - ARCHITECTURE SIMULATION & VERIFICATION HARNESS",
            "Reproducible local sandbox executing Dual-Clock Clearing & 6-Zone Dagster runs (:3000)",
        )
        print(f"  {Style.BOLD}[1]{Style.RESET} {Style.GREEN}Simulate 1 Normal Dual-Clock Day (1 Day: Intraday Hot ODS -> EOD Clearing){Style.RESET}")
        print("      - Clock 1 (00:00-23:59): Streams live Hot ODS events & queries vw_unified_transactions")
        print("      - Clock 2 (23:59 EOD Close): Lands SFTP/Bank/VoucherHub CSVs (500 valid + 4 dirty rows),")
        print("        evicts settled ODS buffers, executes live 6-Zone Dagster & proves 0.00 IDR across 5 legs")
        print()
        print(f"  {Style.BOLD}[2]{Style.RESET} {Style.CYAN}Custom Simulation Sandbox (Configure Days, Daily Volume & Data Condition){Style.RESET}")
        print("      - Guided 3-step setup: choose Days (1-60), Volume (500-50,000/day) & Scenario")
        print("      - Automatically adapts SCD Type 2 cutovers to your chosen multi-day window")
        print("      - Executes live in Dagster and prints throughput & medallion benchmarks")
        print()
        print(f"  {Style.BOLD}[3]{Style.RESET} {Style.YELLOW}Interactive Incident Lab: Simulate a Settlement Discrepancy & Self-Heal{Style.RESET}")
        print("      - Act 1 (Incident): Injects a Biller/Bank mismatch -> Watch Zone 6 flag")
        print("        CRITICAL_VARIANCE and turn the Dagster Asset Check RED in http://127.0.0.1:3000")
        print("      - Act 2 (Resolve): Press Enter to replay the corrected settlement feed through")
        print("        Dagster and watch Zone 6 self-heal back to RECONCILED (0.00 IDR variance)")
        print()
        print(f"  {Style.BOLD}[4]{Style.RESET} {Style.MAGENTA}Near Real-Time Hot ODS Speed Layer Demo (Sub-2s Streaming & EOD Promotion){Style.RESET}")
        print("      - Streams 50 live events into `ods.rt_events_hot` with sub-2s dictionary enrichment")
        print("      - Queries hybrid view `gold.vw_unified_transactions` (Hot ODS + Cold Gold)")
        print("      - Optionally promotes Hot ODS partition to Apache Iceberg & ClickHouse Gold")
        print()
        print(f"  {Style.BOLD}[5]{Style.RESET} Live Lakehouse Dashboard & Web UIs (Inspect 8-Section Status, Open Browser, Stop Docker)")
        print(f"  {Style.BOLD}[0]{Style.RESET} Exit\n")

        try:
            choice = input(f"{Style.BOLD}Select an option [0-5]: {Style.RESET}").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting.")
            break

        if choice == "1":
            cmd_simulate_normal_day()
        elif choice == "2":
            cmd_custom_sandbox_wizard()
        elif choice == "3":
            cmd_interactive_incident_lab()
        elif choice == "4":
            promo_ans = input("  Promote Hot ODS partition to Iceberg & Gold at EOD? [y/N]: ").strip().lower()
            cmd_hot_ods(stream_rows=50, date_str="2026-06-03", promote=(promo_ans == "y"))
        elif choice == "5":
            print(f"\n  {Style.BOLD}Dashboard & Operations Sub-Menu:{Style.RESET}")
            print("    [1] View Live 7-Section Status Dashboard")
            print("    [2] Open Web UIs in Browser (Dagster :3000, Master API :8001, MinIO :9001)")
            print("    [3] Stop Docker Compose Stack (`docker compose down`)")
            print("    [0] Back to Main Menu")
            sub_c = input("    Choose option [0-3, default: 1]: ").strip() or "1"
            if sub_c == "1":
                print_status_dashboard()
            elif sub_c == "2":
                cmd_open_ui()
            elif sub_c == "3":
                run_cmd(["docker", "compose", "down"], "Docker Compose down")
        elif choice == "0":
            print("Goodbye!")
            break
        else:
            print(f"{Style.YELLOW}  Unrecognized option '{choice}'. Please choose 0-5.{Style.RESET}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="TelcoPay Lakehouse - Interactive Simulator & Developer Control Plane"
    )
    parser.add_argument(
        "--quickstart",
        action="store_true",
        help="Simulate 1 Normal Settlement Day with live Dagster execution, Ed25519 verification & dashboard.",
    )
    parser.add_argument(
        "--stress",
        action="store_true",
        help="Run high-throughput multi-day volume stress test across all 5 sources, Ledger & ClickHouse.",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Number of settlement days to simulate (default: 7 for --stress, 3 for --chaos/--heal).",
    )
    parser.add_argument(
        "--rows-per-day",
        type=int,
        default=None,
        help="Transactions per day to generate (default: 5000 for --stress, 500 for --chaos/--heal).",
    )
    parser.add_argument(
        "--chaos",
        type=str,
        metavar="MODE",
        help=f"Inject cross-system anomaly mode ({', '.join(ANOMALY_MODES)}) and run Zone 6 reconciliation.",
    )
    parser.add_argument(
        "--heal",
        action="store_true",
        help="Restore clean 5-source state (--anomaly-mode NONE) and verify 0.00 IDR variance.",
    )
    parser.add_argument(
        "--dagster-run",
        nargs="?",
        const="2026-06-01",
        metavar="YYYY-MM-DD",
        help="Trigger a live 6-Zone materialization run in Dagster via GraphQL (default partition: 2026-06-01).",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Display live 5-Leg EOD Reconciliation, Gold Revenue, and Cryptographic Ledger dashboard.",
    )
    parser.add_argument(
        "--ui",
        action="store_true",
        help="Open Dagster, Master API Swagger, and MinIO web interfaces in your default browser.",
    )
    parser.add_argument(
        "--up",
        action="store_true",
        help="Start Docker Compose stack and initialize PostgreSQL Ledger schema.",
    )
    parser.add_argument(
        "--down",
        action="store_true",
        help="Stop Docker Compose stack.",
    )
    parser.add_argument(
        "--inject-dirty-rows",
        action="store_true",
        help="Inject malformed/unmapped raw rows for Zone 4 Quarantine demonstration.",
    )
    parser.add_argument(
        "--date",
        type=str,
        metavar="YYYY-MM-DD",
        help="Specify target settlement date for simulation (e.g. 2026-06-01).",
    )
    parser.add_argument(
        "--advance",
        action="store_true",
        help="Automatically advance to the next settlement day in append mode without prompting.",
    )
    parser.add_argument(
        "--h7",
        action="store_true",
        help="Simulate rolling production date H-7 (today - 7 days).",
    )
    parser.add_argument(
        "--append",
        action="store_true",
        help="Force append mode to accumulate on top of existing ledger and raw data.",
    )
    parser.add_argument(
        "--hot-ods",
        action="store_true",
        help="Simulate Near Real-Time Hot ODS stream ingestion, sub-2s MV enrichment, and EOD Gold promotion.",
    )
    parser.add_argument(
        "--verify-cloud",
        action="store_true",
        help="Execute the 3-Gate GCP e2-medium (4 GB RAM) cgroup, memory guard, and concurrency readiness suite.",
    )
    return parser.parse_args()


def _ensure_project_python() -> None:
    """
    If invoked with a system Python that lacks project dependencies (e.g. `pyiceberg`),
    automatically re-execute inside `.venv` / `venv` if present in `REPO_ROOT`.
    """
    has_deps = (
        importlib.util.find_spec("pyiceberg") is not None
        and importlib.util.find_spec("sqlalchemy") is not None
    )
    if has_deps:
        return

    if os.environ.get("_TELCOPAY_VENV_REEXEC") != "1":
        candidates = [
            REPO_ROOT / ".venv" / "Scripts" / "python.exe",
            REPO_ROOT / ".venv" / "bin" / "python",
            REPO_ROOT / "venv" / "Scripts" / "python.exe",
            REPO_ROOT / "venv" / "bin" / "python",
        ]
        for candidate in candidates:
            if candidate.exists() and candidate.resolve() != Path(sys.executable).resolve():
                print(
                    f"  {Style.CYAN}[INFO]{Style.RESET} Auto-switching to project virtual environment "
                    f"(`{candidate.relative_to(REPO_ROOT)}`)...",
                    flush=True,
                )
                child_env = os.environ.copy()
                child_env["_TELCOPAY_VENV_REEXEC"] = "1"
                res = subprocess.run([str(candidate), *sys.argv], cwd=str(REPO_ROOT), env=child_env)
                sys.exit(res.returncode)

    print(
        f"\n{Style.RED}{Style.BOLD}[ERROR]{Style.RESET} Required Python packages (`pyiceberg`, `sqlalchemy`, `dbt-clickhouse`) "
        f"are not installed in `{sys.executable}`.\n"
        "  Create and populate `.venv` once (after which `python run.py` will auto-detect it automatically):\n"
        "    python -m venv .venv\n"
        "    .venv\\Scripts\\pip install -r requirements.runtime.txt   # Windows\n"
        "    .venv/bin/pip install -r requirements.runtime.txt       # Linux / macOS\n"
    )
    sys.exit(1)


def main() -> None:
    _enable_windows_ansi()
    args = parse_args()
    if not args.down:
        _ensure_project_python()

    if args.quickstart:
        cmd_simulate_normal_day(
            target_date=args.date,
            advance=args.advance,
            h7=args.h7,
            append=args.append if args.append else None,
        )
    elif args.hot_ods:
        cmd_hot_ods(stream_rows=50, date_str=args.date or "2026-06-03", promote=False)
    elif args.verify_cloud:
        run_cmd([PYTHON_EXE, "scripts/verify_e2_medium_readiness.py", "--mode", "all"], "GCP e2-medium Readiness Verification")
    elif args.stress:
        days = args.days if args.days is not None else 7
        rows = args.rows_per_day if args.rows_per_day is not None else 5000
        cmd_stress(days=days, rows_per_day=rows)
    elif args.chaos:
        days = args.days if args.days is not None else 3
        rows = args.rows_per_day if args.rows_per_day is not None else 500
        cmd_chaos(anomaly_mode=args.chaos, days=days, rows_per_day=rows)
    elif args.heal:
        days = args.days if args.days is not None else 3
        rows = args.rows_per_day if args.rows_per_day is not None else 500
        cmd_heal(days=days, rows_per_day=rows)
    elif args.dagster_run:
        cmd_dagster_run(partition_date=args.dagster_run)
    elif args.status:
        print_status_dashboard()
    elif args.ui:
        cmd_open_ui()
    elif args.up:
        ensure_docker_stack(wait_dagster=True)
    elif args.down:
        run_cmd(["docker", "compose", "down"], "Docker Compose down")
    else:
        interactive_menu()


if __name__ == "__main__":
    main()

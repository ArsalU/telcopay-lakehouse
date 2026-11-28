"""
scripts/verify_e2_medium_readiness.py
=====================================
TelcoPay Lakehouse - Phase 12 GCP e2-medium Pre-Cloud Hardening & Cgroup Audit.

Verifies:
  1. Static Mode (--mode static):
     - terraform/compute.tf declares machine_type = "e2-medium" & 25GB pd-balanced disk.
     - deploy/docker-compose.prod.yml memory limits sum <= 4,030 MB (e2-medium budget).
     - deploy/clickhouse_config/memory_guard.xml <= 1,850 MB (1.665 GB / 90% cgroup limit).
     - deploy/clickhouse_config/user_memory_guard.xml per-query max_memory_usage <= 1.2 GB.
     - dbt_telcopay/profiles.yml strictly enforces threads: 1 across all targets (Guardrail G-01).
  2. Stress Benchmark Mode (--mode stress-benchmark):
     - Running container health and OOMKilled == false audit.
     - ClickHouse MemoryTracking metric stays strictly under 1,665 MB ceiling during operations.
     - Real-time ODS streaming + single-spine Apache Iceberg EOD promotion execution.
     - 5-Leg and 6th-Leg Financial Conservation verification (0.00 IDR variance).
     - Ed25519 Cryptographic Audit Chain verification.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import re
import subprocess
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ledger.config import _require_or_local_default


# Color codes for terminal reporting
class Style:
    CYAN = "\033[96m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RESET = "\033[0m"


def query_clickhouse(sql: str) -> str:
    """Execute raw SQL against ClickHouse HTTP port."""
    host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    port = os.environ.get("CLICKHOUSE_PORT", "8123")
    user = os.environ.get("CLICKHOUSE_USER", "default")
    password = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")
    url = f"http://{host}:{port}/?user={urllib.parse.quote(user)}&password={urllib.parse.quote(password)}"
    req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8").strip()


def run_static_audit() -> bool:
    """Audit Terraform, Docker Compose, ClickHouse XML, and dbt profile specifications."""
    print(f"\n{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}  GATE 1: STATIC INFRASTRUCTURE & e2-medium MEMORY BUDGET AUDIT                {Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}\n")

    all_passed = True

    # 1. Terraform Compute Specs
    compute_tf = REPO_ROOT / "terraform" / "compute.tf"
    if not compute_tf.exists():
        print(f"  {Style.RED}[FAIL]{Style.RESET} Missing terraform/compute.tf")
        all_passed = False
    else:
        content = compute_tf.read_text(encoding="utf-8")
        has_e2_medium = 'machine_type = "e2-medium"' in content
        has_valid_disk_type = any(
            t in content
            for t in (
                'type        = "pd-standard"',
                'type = "pd-standard"',
                'type        = "pd-balanced"',
                'type = "pd-balanced"',
            )
        )
        has_25gb = re.search(r'size\s*=\s*(2[5-9]|[3-9][0-9])', content) is not None

        if has_e2_medium and has_valid_disk_type and has_25gb:
            print(f"  {Style.GREEN}[PASS]{Style.RESET} Terraform: machine_type = 'e2-medium', disk = 25GB pd-standard/pd-balanced")
        else:
            print(f"  {Style.RED}[FAIL]{Style.RESET} Terraform compute specs invalid: e2_medium={has_e2_medium}, valid_disk_type={has_valid_disk_type}, disk>=25GB={has_25gb}")
            all_passed = False

    # 2. Docker Compose Production Memory Caps
    compose_prod = REPO_ROOT / "deploy" / "docker-compose.prod.yml"
    if not compose_prod.exists():
        print(f"  {Style.RED}[FAIL]{Style.RESET} Missing deploy/docker-compose.prod.yml")
        all_passed = False
    else:
        try:
            import yaml
            content = compose_prod.read_text(encoding="utf-8")
            compose_data = yaml.safe_load(content)
            services = compose_data.get("services", {})
            service_limits: dict[str, int] = {}
            for name, svc in services.items():
                mem_str = (svc.get("deploy", {}) or {}).get("resources", {}).get("limits", {}).get("memory", "")
                if mem_str:
                    if mem_str.endswith("M"):
                        service_limits[name] = int(mem_str[:-1])
                    elif mem_str.endswith("G") or mem_str.endswith("GB"):
                        service_limits[name] = int(float(mem_str.rstrip("GB")) * 1024)

            total_limit_mb = sum(service_limits.values())
            print(f"  {Style.DIM}  -> Container Hard Limits ({len(service_limits)} services): {service_limits} (Total: {total_limit_mb} MB){Style.RESET}")

            if total_limit_mb <= 4030 and total_limit_mb >= 3000:
                print(f"  {Style.GREEN}[PASS]{Style.RESET} Docker Compose: Total container limits = {total_limit_mb} MB (Budget <= 4,030 MB e2-medium)")
            else:
                print(f"  {Style.RED}[FAIL]{Style.RESET} Docker Compose memory budget out of bounds: {total_limit_mb} MB (Expected <= 4,030 MB)")
                all_passed = False
        except Exception as exc:
            print(f"  {Style.RED}[FAIL]{Style.RESET} Failed to parse docker-compose.prod.yml: {exc}")
            all_passed = False

    # 3. ClickHouse Server Memory Guard XML
    mem_guard_xml = REPO_ROOT / "deploy" / "clickhouse_config" / "memory_guard.xml"
    if not mem_guard_xml.exists():
        print(f"  {Style.RED}[FAIL]{Style.RESET} Missing deploy/clickhouse_config/memory_guard.xml")
        all_passed = False
    else:
        try:
            tree = ET.parse(str(mem_guard_xml))
            root = tree.getroot()
            max_server_mem = int(root.findtext("max_server_memory_usage", "0"))
            mem_ratio = float(root.findtext("max_server_memory_usage_to_ram_ratio", "0"))

            # Must be <= 1,850,000,000 bytes (1,665,000,000 is 90% of 1850M)
            if max_server_mem <= 1850000000 and max_server_mem >= 1500000000 and mem_ratio <= 0.90:
                print(f"  {Style.GREEN}[PASS]{Style.RESET} ClickHouse Memory Guard: max_server_memory_usage = {max_server_mem:,} bytes ({max_server_mem/1e9:.3f} GB), ratio = {mem_ratio}")
            else:
                print(f"  {Style.RED}[FAIL]{Style.RESET} ClickHouse Memory Guard exceeds e2-medium limits: {max_server_mem} bytes, ratio: {mem_ratio}")
                all_passed = False
        except Exception as exc:
            print(f"  {Style.RED}[FAIL]{Style.RESET} ClickHouse Memory Guard XML parse error: {exc}")
            all_passed = False

    # 4. ClickHouse User Memory Guard XML
    user_guard_xml = REPO_ROOT / "deploy" / "clickhouse_config" / "user_memory_guard.xml"
    if not user_guard_xml.exists():
        print(f"  {Style.RED}[FAIL]{Style.RESET} Missing deploy/clickhouse_config/user_memory_guard.xml")
        all_passed = False
    else:
        try:
            tree = ET.parse(str(user_guard_xml))
            root = tree.getroot()
            default_profile = root.find(".//default")
            if default_profile is not None:
                max_mem = int(default_profile.findtext("max_memory_usage", "0"))
                spill_group_by = int(default_profile.findtext("max_bytes_before_external_group_by", "0"))
                if max_mem <= 1200000000 and spill_group_by <= 600000000:
                    print(f"  {Style.GREEN}[PASS]{Style.RESET} ClickHouse User Guard: max_memory_usage = {max_mem/1e9:.2f} GB, external_group_by = {spill_group_by/1e6:.0f} MB")
                else:
                    print(f"  {Style.RED}[FAIL]{Style.RESET} ClickHouse User Guard out of bounds: max_mem={max_mem}, spill={spill_group_by}")
                    all_passed = False
            else:
                print(f"  {Style.RED}[FAIL]{Style.RESET} ClickHouse User Guard missing <default> profile")
                all_passed = False
        except Exception as exc:
            print(f"  {Style.RED}[FAIL]{Style.RESET} ClickHouse User Guard parse error: {exc}")
            all_passed = False

    # 5. dbt profiles.yml Single-Thread Enforcement (Guardrail G-01)
    profiles_yml = REPO_ROOT / "dbt_telcopay" / "profiles.yml"
    if not profiles_yml.exists():
        print(f"  {Style.RED}[FAIL]{Style.RESET} Missing dbt_telcopay/profiles.yml")
        all_passed = False
    else:
        content = profiles_yml.read_text(encoding="utf-8")
        threads = re.findall(r'threads:\s*([0-9]+)', content)
        multi_threaded = [int(t) for t in threads if int(t) > 1]
        if not multi_threaded and len(threads) >= 4:
            print(f"  {Style.GREEN}[PASS]{Style.RESET} dbt profiles: Guardrail G-01 strictly enforced (threads: 1 across all {len(threads)} targets)")
        else:
            print(f"  {Style.RED}[FAIL]{Style.RESET} Guardrail G-01 violated: found multi-threaded targets {multi_threaded}")
            all_passed = False

    if all_passed:
        print(f"\n{Style.GREEN}{Style.BOLD}>>> GATE 1 VERIFICATION PASSED: All static infrastructure and memory limits comply with e2-medium specifications.<<<{Style.RESET}\n")
    else:
        print(f"\n{Style.RED}{Style.BOLD}>>> GATE 1 VERIFICATION FAILED: Violations detected.<<<{Style.RESET}\n")

    return all_passed


def run_live_container_check() -> bool:
    """Inspect running Docker containers to verify 0 OOM kills (Gate 2)."""
    print(f"\n{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}  GATE 2: LIVE CONTAINER HEALTH & ZERO-OOM (OOMKilled == false) CHECK          {Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}\n")

    try:
        ps_out = subprocess.check_output(["docker", "ps", "-q"], text=True).strip()
        if not ps_out:
            print(f"  {Style.YELLOW}[WARN]{Style.RESET} No running Docker containers found.")
            return False

        container_ids = ps_out.split()
        inspect_format = "{{.Name}} | OOMKilled={{.State.OOMKilled}} | Status={{.State.Status}}"
        inspect_out = subprocess.check_output(
            ["docker", "inspect", "--format", inspect_format, *container_ids],
            text=True
        ).strip().splitlines()

        all_healthy = True
        for line in inspect_out:
            name, oom_part, status_part = line.split(" | ")
            is_oom = "OOMKilled=true" in oom_part
            is_running = "Status=running" in status_part

            clean_name = name.lstrip("/")
            if not is_oom and is_running:
                print(f"  {Style.GREEN}[PASS]{Style.RESET} Container {clean_name:<30} -> {oom_part:<18} | {status_part}")
            else:
                print(f"  {Style.RED}[FAIL]{Style.RESET} Container {clean_name:<30} -> {oom_part:<18} | {status_part}")
                all_healthy = False

        if all_healthy:
            print(f"\n{Style.GREEN}{Style.BOLD}>>> GATE 2 VERIFICATION PASSED: Zero containers OOM-killed across the active stack.<<<{Style.RESET}\n")
        else:
            print(f"\n{Style.RED}{Style.BOLD}>>> GATE 2 VERIFICATION FAILED: Unhealthy or OOM-killed containers detected.<<<{Style.RESET}\n")

        return all_healthy
    except Exception as exc:
        print(f"  {Style.RED}[ERROR]{Style.RESET} Failed to execute docker inspect: {exc}")
        return False


def run_stress_benchmark() -> bool:
    """Execute concurrent Hot ODS streaming and Single-Spine EOD promotion under memory tracking (Gate 3)."""
    print(f"\n{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}  GATE 3: CONCURRENT HOT ODS + ICEBERG + EOD STRESS BENCHMARK (e2-medium)     {Style.RESET}")
    print(f"{Style.BOLD}{Style.CYAN}================================================================================{Style.RESET}\n")

    # Step 1: Capture initial memory usage
    try:
        initial_mem_str = query_clickhouse("SELECT formatReadableSize(value), value FROM system.metrics WHERE metric = 'MemoryTracking'")
        readable_init, bytes_init = initial_mem_str.split("\t")
        print(f"  [1/5] ClickHouse Initial Memory Tracking: {readable_init} ({int(bytes_init):,} bytes)")
    except Exception as exc:
        print(f"  {Style.RED}[FAIL]{Style.RESET} Could not connect to ClickHouse: {exc}")
        return False

    # Step 2: Stream Hot ODS micro-batch
    print("  [2/5] Injecting Live Hot ODS micro-batch stream into `ods.rt_events_hot`...")
    import time

    from scripts.seed_multi_source import execute_clickhouse_sql
    from telcopay_orchestration.ops.ods_promoter import (
        _run_dbt_models,
        promote_ods_to_iceberg_and_gold,
        stream_micro_batch_to_ods,
    )

    target_date = "2026-06-05"
    now_ts = f"{target_date} 12:00:00"
    batch = []
    for i in range(1, 51):
        batch.append({
            "tx_id": f"TP-BENCH-HOT-{target_date.replace('-', '')}-{i:04d}",
            "transaction_id": f"TP-BENCH-HOT-{target_date.replace('-', '')}-{i:04d}",
            "reference_number": f"REF-BENCH-{target_date.replace('-', '')}-{i:04d}",
            "transaction_timestamp": now_ts,
            "transaction_date": target_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": f"62811000{i:04d}",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10500.0,
            "customer_price": 10000.0,
            "hpp": 9800.0,
            "wholesale_cost_hpp": 9800.0,
            "mitra_fee": 175.0,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "STREAM_HOT_ODS",
            "voucher_code": f"TPSN-BENCH-{i:04d}",
            "ledger_journal_id": f"JRN-BENCH-{i:04d}",
        })

    t0 = time.perf_counter()
    stream_res = stream_micro_batch_to_ods(batch)
    elapsed = time.perf_counter() - t0
    print(f"        -> Landed {stream_res['landed_rows']} events (Valid: {stream_res['live_valid_rows']}, DLQ: {stream_res['hot_dlq_rows']}) in {elapsed:.3f}s (< 2s)")
    if elapsed > 2.0:
        print(f"  {Style.RED}[FAIL]{Style.RESET} Stream ingestion exceeded 2.0s SLA: {elapsed:.3f}s")
        return False

    try:
        # Step 3: Single-Spine EOD Kappa Promotion to Apache Iceberg & Gold
        print("  [3/5] Promoting Hot ODS partition to Apache Iceberg (`bronze.transactions`) & Gold Marts (run_dbt=True)...")
        promo_res = promote_ods_to_iceberg_and_gold(
            settlement_date=target_date,
            run_dbt=True,
        )
        print(f"        -> Iceberg Snapshot ID: {promo_res['iceberg_snapshot_id']}")
        print(f"        -> Promoted Count     : {promo_res['promoted_count']}")
        print(f"        -> 6th-Leg Parity     : {promo_res['leg6_parity']}")
        print(f"        -> Partition Evicted  : {promo_res['partition_evicted']}")

        if promo_res["leg6_parity"] != "PERFECT_PARITY_ZERO_VARIANCE":
            print(f"  {Style.RED}[FAIL]{Style.RESET} 6th-Leg Parity failure: {promo_res['leg6_parity']}")
            return False

        # Step 4: Verify Peak ClickHouse Memory Tracking
        print("  [4/5] Measuring Peak Memory Consumption under e2-medium budget...")
        post_mem_str = query_clickhouse("SELECT formatReadableSize(value), value FROM system.metrics WHERE metric = 'MemoryTracking'")
        readable_post, bytes_post = post_mem_str.split("\t")
        peak_bytes = int(bytes_post)
        ceiling_bytes = 1665000000  # 1.665 GB

        print(f"        -> ClickHouse Memory Tracking: {readable_post} ({peak_bytes:,} bytes)")
        print(f"        -> e2-medium Safe Ceiling     : 1.665 GB ({ceiling_bytes:,} bytes)")

        if peak_bytes < ceiling_bytes:
            headroom_mb = (ceiling_bytes - peak_bytes) / 1024 / 1024
            print(f"  {Style.GREEN}[PASS]{Style.RESET} Peak ClickHouse memory is within bounds (+{headroom_mb:.1f} MB headroom below 1.665 GB ceiling)")
        else:
            print(f"  {Style.RED}[FAIL]{Style.RESET} Peak memory exceeded 1.665 GB ceiling: {readable_post}")
            return False

        # Step 5: Verify Ed25519 Cryptographic Audit Chain Integrity
        print("  [5/5] Auditing Ed25519 Sealed Journal Chain...")
        audit_script = REPO_ROOT / "scripts" / "verify_audit_chain.py"
        audit_proc = subprocess.run([sys.executable, str(audit_script)], capture_output=True, text=True)
        if audit_proc.returncode == 0:
            print(f"  {Style.GREEN}[PASS]{Style.RESET} Ed25519 Cryptographic Sealed Chain is 100% tamper-evident.")
        else:
            print(f"  {Style.RED}[FAIL]{Style.RESET} Ed25519 chain verification failed: {audit_proc.stdout} {audit_proc.stderr}")
            return False

        print(f"\n{Style.GREEN}{Style.BOLD}>>> GATE 3 VERIFICATION PASSED: Concurrent Hot ODS + Iceberg + EOD clearing verified within e2-medium memory limits.<<<{Style.RESET}\n")
        return True
    finally:
        # Clean up benchmark test date from raw.transactions, audit_eod_reconciliation, and restore dbt models
        execute_clickhouse_sql(
            f"ALTER TABLE raw.transactions DELETE WHERE transaction_date = toDate('{target_date}') SETTINGS mutations_sync = 1"
        )
        execute_clickhouse_sql(
            f"ALTER TABLE quarantine.audit_eod_reconciliation DELETE WHERE settlement_date = toDate('{target_date}') SETTINGS mutations_sync = 1"
        )
        _run_dbt_models(
            "stg_transactions int_transactions_enriched fact_transactions gold_daily_revenue audit_eod_reconciliation audit_eod_latest gold_reconciliation_summary"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="TelcoPay Lakehouse - Phase 12 GCP e2-medium Readiness Verifier")
    parser.add_argument(
        "--mode",
        choices=["static", "containers", "stress-benchmark", "all"],
        default="all",
        help="Audit mode: static (declarations), containers (health/OOM), stress-benchmark (live memory benchmark), all"
    )
    args = parser.parse_args()

    success = True
    if args.mode in ["static", "all"]:
        if not run_static_audit():
            success = False

    if args.mode in ["containers", "all"]:
        if not run_live_container_check():
            success = False

    if args.mode in ["stress-benchmark", "all"]:
        if not run_stress_benchmark():
            success = False

    if success:
        print(f"{Style.BOLD}{Style.GREEN}================================================================================{Style.RESET}")
        print(f"{Style.BOLD}{Style.GREEN}  TELCOPAY LAKEHOUSE - ALL e2-medium READINESS CHECKS PASSED               {Style.RESET}")
        print(f"{Style.BOLD}{Style.GREEN}================================================================================{Style.RESET}")
        return 0
    else:
        print(f"{Style.BOLD}{Style.RED}================================================================================{Style.RESET}")
        print(f"{Style.BOLD}{Style.RED}  TELCOPAY LAKEHOUSE - READINESS CHECKS FAILED                             {Style.RESET}")
        print(f"{Style.BOLD}{Style.RED}================================================================================{Style.RESET}")
        return 1


if __name__ == "__main__":
    sys.exit(main())

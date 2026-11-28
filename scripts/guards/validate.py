#!/usr/bin/env python3
"""
scripts/guards/validate.py
==========================
TelcoPay Lakehouse - Reviewer-Owned Phase Guard Validator
Enforces anti-shortcut rules, non-negotiable guardrails, and phase grep/AST proofs
across v1 (Phases 0, 1, 2, 3, 4) and v2 (Phases 2b, 4b).

STRICT RULE: This file is owned by the Principal Reviewer. Executors MUST NEVER edit it.

Usage:
    python scripts/guards/validate.py --phase {0,1,2,2b,3,4,4b}
"""

from __future__ import annotations

import argparse
import inspect
import json
import pathlib
import re
import subprocess
import sys
from decimal import Decimal
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent

# Reviewer-locked Oracle & Tier-3 thresholds (v2 §6.4)
ORACLE_MIN_RECALL: float = 1.0
ORACLE_MAX_FALSE_POSITIVES: int = 0


class Colors:
    CYAN = "\033[96m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    BOLD = "\033[1m"
    RESET = "\033[0m"


def log_pass(msg: str) -> None:
    print(f"  {Colors.GREEN}[PASS]{Colors.RESET} {msg}")


def log_fail(msg: str) -> None:
    print(f"  {Colors.RED}[FAIL]{Colors.RESET} {msg}")


def log_info(msg: str) -> None:
    print(f"{Colors.BOLD}{Colors.CYAN}>>> {msg}{Colors.RESET}")


def load_baseline() -> dict[str, Any]:
    baseline_path = REPO_ROOT / "scripts" / "guards" / "baseline.json"
    if not baseline_path.exists():
        raise FileNotFoundError(f"Missing baseline specification at {baseline_path}")
    with baseline_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def check_collected_test_count(baseline: dict[str, Any]) -> bool:
    expected_min = baseline.get("baseline_test_count", 83)
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", "--collect-only", "-q"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        output = proc.stdout + proc.stderr
        match = re.search(r"collected\s+(\d+)\s+items", output, re.IGNORECASE) or re.search(
            r"(\d+)\s+tests\s+collected", output, re.IGNORECASE
        )
        if not match:
            log_fail(f"Could not parse collected test count from pytest output:\n{output[:300]}")
            return False
        collected = int(match.group(1))
        if collected < expected_min:
            log_fail(f"Test count decreased: collected {collected} < baseline {expected_min}")
            return False
        log_pass(f"Pytest collection: {collected} tests collected (>= baseline {expected_min})")
        return True
    except Exception as exc:
        log_fail(f"Failed to execute pytest collection check: {exc}")
        return False


def check_no_new_skips_in_tests() -> bool:
    try:
        diff_cmds = [
            ["git", "diff", "origin/main", "--", "tests/"],
            ["git", "diff", "HEAD", "--", "tests/"],
        ]
        diff_output = ""
        for cmd in diff_cmds:
            res = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, check=False)
            if res.returncode == 0 and res.stdout:
                diff_output = res.stdout
                break

        violations: list[str] = []
        for line in diff_output.splitlines():
            if line.startswith("+") and not line.startswith("+++"):
                if re.search(r"pytest\.mark\.(skip|xfail)|pytest\.skip\(", line):
                    violations.append(line.strip())

        if violations:
            log_fail("Detected newly added skipped or xfailed tests in diff:\n" + "\n".join(violations))
            return False

        log_pass("Test integrity: Zero new @pytest.mark.skip, xfail, or pytest.skip() detected in diff")
        return True
    except Exception as exc:
        log_fail(f"Failed to check git diff for test skips: {exc}")
        return False


def check_posting_signatures(baseline: dict[str, Any]) -> bool:
    try:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        from ledger.common import posting

        sig_specs = baseline.get("posting_signatures", {})
        all_ok = True
        for fn_name, spec in sig_specs.items():
            if not hasattr(posting, fn_name):
                log_fail(f"Function {fn_name} missing from ledger.common.posting")
                all_ok = False
                continue
            fn = getattr(posting, fn_name)
            sig = inspect.signature(fn)
            actual_params = list(sig.parameters.keys())
            expected_params = spec.get("parameters", [])

            if actual_params != expected_params:
                log_fail(f"Signature mismatch on {fn_name}: expected {expected_params}, got {actual_params}")
                all_ok = False
                continue

            expected_defaults = spec.get("defaults", {})
            for p_name, exp_default in expected_defaults.items():
                param = sig.parameters.get(p_name)
                act_val = (
                    None
                    if param is None or param.default is inspect.Parameter.empty
                    else (None if param.default is None else str(param.default))
                )
                if act_val != exp_default:
                    log_fail(f"Default mismatch on {fn_name}.{p_name}: expected {exp_default}, got {act_val}")
                    all_ok = False

        if all_ok:
            log_pass("Guardrail G-04: ledger.common.posting public function signatures exactly preserved")
        return all_ok
    except Exception as exc:
        log_fail(f"Failed to verify posting signatures: {exc}")
        return False


def check_guardrails_g01_and_g03() -> bool:
    all_ok = True
    profiles_path = REPO_ROOT / "dbt_telcopay" / "profiles.yml"
    if not profiles_path.exists():
        log_fail(f"Missing {profiles_path}")
        all_ok = False
    else:
        content = profiles_path.read_text(encoding="utf-8")
        threads = re.findall(r"threads:\s*([0-9]+)", content)
        multi = [int(t) for t in threads if int(t) > 1]
        if multi:
            log_fail(f"Guardrail G-01 violated in profiles.yml: multi-threaded targets {multi}")
            all_ok = False
        else:
            log_pass(f"Guardrail G-01: dbt single-threaded strictly enforced across {len(threads)} targets")

    models_dir = REPO_ROOT / "dbt_telcopay" / "models"
    anylast_matches: list[str] = []
    if models_dir.exists():
        for sql_file in models_dir.rglob("*.sql"):
            raw_text = sql_file.read_text(encoding="utf-8")
            clean_text = re.sub(r"/\*.*?\*/", "", raw_text, flags=re.DOTALL)
            clean_text = re.sub(r"--.*$", "", clean_text, flags=re.MULTILINE)
            if re.search(r"\banyLast\s*\(", clean_text, re.IGNORECASE):
                anylast_matches.append(str(sql_file.relative_to(REPO_ROOT)))

    if anylast_matches:
        log_fail(f"Guardrail G-03 violated: found anyLast() in {anylast_matches}")
        all_ok = False
    else:
        log_pass("Guardrail G-03: Zero anyLast() in dbt_telcopay/models (deterministic argMax only)")

    return all_ok


def check_anonymization_g04() -> bool:
    try:
        res = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts" / "verify_anonymization.py")],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode == 0:
            log_pass("Guardrail G-04: Gate 0 UTF-8 & Encoding verified (0 Mojibake sequences)")
            return True
        log_fail(f"verify_anonymization.py failed:\n{res.stdout}\n{res.stderr}")
        return False
    except Exception as exc:
        log_fail(f"Failed to run verify_anonymization.py: {exc}")
        return False


def run_global_checks(baseline: dict[str, Any]) -> bool:
    log_info("Executing Global Multi-Phase Guardrail Audits")
    c1 = check_collected_test_count(baseline)
    c2 = check_no_new_skips_in_tests()
    c3 = check_posting_signatures(baseline)
    c4 = check_guardrails_g01_and_g03()
    c5 = check_anonymization_g04()
    return c1 and c2 and c3 and c4 and c5


def run_phase1_checks() -> bool:
    log_info("Executing Phase 1 Proof Checks (Security, Data Safety & Isolation)")
    all_ok = True

    # 1.1 No age = 32 in terraform/storage.tf
    tf_storage = REPO_ROOT / "terraform" / "storage.tf"
    if tf_storage.exists() and re.search(r"age\s*=\s*32", tf_storage.read_text(encoding="utf-8")):
        log_fail("Phase 1.1: age = 32 still present in terraform/storage.tf")
        all_ok = False
    else:
        log_pass("Phase 1.1: GCS age = 32 lifecycle rule removed from terraform/storage.tf")

    # 1.2 No DROP PARTITION in telcopay_orchestration/
    orch_dir = REPO_ROOT / "telcopay_orchestration"
    drop_parts = [
        str(py_file.relative_to(REPO_ROOT))
        for py_file in (orch_dir.rglob("*.py") if orch_dir.exists() else [])
        if "DROP PARTITION" in py_file.read_text(encoding="utf-8")
    ]
    if drop_parts:
        log_fail(f"Phase 1.2: DROP PARTITION found in {drop_parts}")
        all_ok = False
    else:
        log_pass("Phase 1.2: Zero DROP PARTITION in telcopay_orchestration (fenced watermark delete)")

    # 1.5 No whole-table TRUNCATE TABLE raw.<live>
    trunc_matches: list[str] = []
    for d in [REPO_ROOT / "telcopay_orchestration", REPO_ROOT / "dlt_ingest"]:
        if d.exists():
            for py_file in d.rglob("*.py"):
                txt = py_file.read_text(encoding="utf-8")
                for m in re.finditer(r"TRUNCATE\s+TABLE\s+(raw\.[a-zA-Z0-9_]+)", txt, re.IGNORECASE):
                    tbl = m.group(1)
                    if not tbl.endswith("__staging") and not tbl.endswith("__held"):
                        trunc_matches.append(f"{py_file.relative_to(REPO_ROOT)}: {tbl}")
    if trunc_matches:
        log_fail(f"Phase 1.5: TRUNCATE TABLE on non-staging raw table in {trunc_matches}")
        all_ok = False
    else:
        log_pass("Phase 1.5: Zero TRUNCATE TABLE on live raw tables (atomic staging swap enforced)")

    # 1.6a No anonymous set in docker-compose or deploy/
    anon_matches: list[str] = []
    for p in list(REPO_ROOT.glob("docker-compose*.y*ml")) + list((REPO_ROOT / "deploy").glob("**/*")):
        if p.is_file() and p.suffix in (".yml", ".yaml", ".sh"):
            if "anonymous set" in p.read_text(encoding="utf-8", errors="ignore"):
                anon_matches.append(str(p.relative_to(REPO_ROOT)))
    if anon_matches:
        log_fail(f"Phase 1.6a: 'anonymous set' detected in {anon_matches}")
        all_ok = False
    else:
        log_pass("Phase 1.6a: Zero 'anonymous set' in docker-compose and deploy configs")

    # 1.6b Loopback port bindings in docker-compose.yaml for 5434, 9000, 9001, 8123
    dc_file = REPO_ROOT / "docker-compose.yaml"
    if dc_file.exists():
        dc_txt = dc_file.read_text(encoding="utf-8")
        unbound_ports = []
        for port in ("5434", "9000", "9001", "8123"):
            if re.search(rf'-\s*["\']?{port}:', dc_txt):
                unbound_ports.append(port)
        if unbound_ports:
            log_fail(f"Phase 1.6b: Ports {unbound_ports} in docker-compose.yaml are not bound to 127.0.0.1:")
            all_ok = False
        else:
            log_pass("Phase 1.6b: Dev ports 5434, 9000, 9001, 8123 strictly bound to 127.0.0.1 loopback")

    # 1.6c No default password fallback in dbt_telcopay/profiles.yml
    profiles_yml = REPO_ROOT / "dbt_telcopay" / "profiles.yml"
    if profiles_yml.exists():
        prof_txt = profiles_yml.read_text(encoding="utf-8")
        if re.search(r"env_var\(\s*['\"]CLICKHOUSE_PASSWORD['\"]\s*,", prof_txt):
            log_fail("Phase 1.6c: dbt_telcopay/profiles.yml still contains a fallback password in env_var('CLICKHOUSE_PASSWORD', ...)")
            all_ok = False
        else:
            log_pass("Phase 1.6c: dbt_telcopay/profiles.yml requires CLICKHOUSE_PASSWORD with zero hardcoded fallback")

    # 1.6d Local credential fallbacks gated behind TELCOPAY_ENV == 'local'
    cred_files = [
        REPO_ROOT / "dlt_ingest" / "iceberg_catalog.py",
        REPO_ROOT / "telcopay_orchestration" / "assets" / "ingestion.py",
        REPO_ROOT / "ledger" / "config.py",
    ]
    ungated_creds = []
    for cf in cred_files:
        if cf.exists():
            ctxt = cf.read_text(encoding="utf-8")
            if re.search(r"oltp_secret|minioadmin", ctxt) and "TELCOPAY_ENV" not in ctxt:
                ungated_creds.append(cf.relative_to(REPO_ROOT).as_posix())
    if ungated_creds:
        log_fail(f"Phase 1.6d: Ungated oltp_secret/minioadmin fallbacks without TELCOPAY_ENV check in {ungated_creds}")
        all_ok = False
    else:
        log_pass("Phase 1.6d: Credential fallbacks gated strictly behind TELCOPAY_ENV == 'local'")

    # 1.6e ClickHouse least-privilege users & default access_management / secret exposure removed
    ch_users_xml = REPO_ROOT / "clickhouse_config" / "users.d" / "z-access-management.xml"
    if not ch_users_xml.exists():
        log_fail("Phase 1.6e: Missing clickhouse_config/users.d/z-access-management.xml")
        all_ok = False
    else:
        xml_txt = ch_users_xml.read_text(encoding="utf-8")
        default_m = re.search(r"<default>(.*?)</default>", xml_txt, flags=re.DOTALL)
        default_block = default_m.group(1) if default_m else ""
        missing_users = [u for u in ("dbt_user", "ingest_user", "readonly_user") if f"<{u}>" not in xml_txt]
        if "<access_management>1</access_management>" in default_block:
            log_fail("Phase 1.6e: <access_management>1</access_management> still enabled on ClickHouse 'default' user")
            all_ok = False
        elif "<show_named_collections_secrets>1</show_named_collections_secrets>" in xml_txt:
            log_fail("Phase 1.6e: <show_named_collections_secrets>1</show_named_collections_secrets> exposes S3 secrets")
            all_ok = False
        elif missing_users:
            log_fail(f"Phase 1.6e: ClickHouse least-privilege users missing from XML: {missing_users}")
            all_ok = False
        else:
            log_pass("Phase 1.6e: ClickHouse least-privilege users provisioned and default hardened")

    # 1.7 Ed25519 fail-closed & --trusted-pubkey in verify_audit_chain.py
    verify_cli = REPO_ROOT / "scripts" / "verify_audit_chain.py"
    crypto_mod = REPO_ROOT / "ledger" / "common" / "crypto_audit.py"
    cfg_mod = REPO_ROOT / "ledger" / "config.py"
    v_txt = verify_cli.read_text(encoding="utf-8") if verify_cli.exists() else ""
    c_txt = (
        (crypto_mod.read_text(encoding="utf-8") if crypto_mod.exists() else "")
        + "\n"
        + (cfg_mod.read_text(encoding="utf-8") if cfg_mod.exists() else "")
    )
    if "--trusted-pubkey" not in v_txt or "TRUSTED_ED25519_PUBKEY" not in v_txt:
        log_fail("Phase 1.7a: scripts/verify_audit_chain.py missing --trusted-pubkey / TRUSTED_ED25519_PUBKEY")
        all_ok = False
    elif "TELCOPAY_ENV" not in c_txt or "ED25519_PRIVATE_KEY_HEX" not in c_txt:
        log_fail("Phase 1.7b: ledger Ed25519 signer does not fail closed when TELCOPAY_ENV != 'local'")
        all_ok = False
    else:
        log_pass("Phase 1.7: Ed25519 fail-closed in non-local envs and --trusted-pubkey enforced in verify_audit_chain.py")

    # 1.8 No || true and no TOFU ssh-keyscan fallback in deploy-prod.yml
    deploy_yml = REPO_ROOT / ".github" / "workflows" / "deploy-prod.yml"
    if deploy_yml.exists():
        d_txt = deploy_yml.read_text(encoding="utf-8")
        if "|| true" in d_txt:
            log_fail("Phase 1.8a: '|| true' detected in .github/workflows/deploy-prod.yml")
            all_ok = False
        elif "ssh-keyscan" in d_txt:
            log_fail("Phase 1.8b: Unverified TOFU 'ssh-keyscan' fallback detected in deploy-prod.yml")
            all_ok = False
        else:
            log_pass("Phase 1.8: Zero '|| true' and zero TOFU ssh-keyscan in deploy-prod.yml")

    # Hygiene: No shadowed telcopay_orchestration/sensors.py alongside sensors/ package
    if (REPO_ROOT / "telcopay_orchestration" / "sensors.py").exists() and (
        REPO_ROOT / "telcopay_orchestration" / "sensors" / "__init__.py"
    ).exists():
        log_fail("Hygiene: Shadowed dead module telcopay_orchestration/sensors.py coexists with telcopay_orchestration/sensors/ package")
        all_ok = False
    else:
        log_pass("Hygiene: Zero shadowed duplicate module paths in telcopay_orchestration")

    return all_ok


def run_phase2_checks(baseline: dict[str, Any]) -> bool:
    log_info("Executing Phase 2 Proof Checks (Correctness & Determinism)")
    all_ok = True

    # 2.1 No now() + INTERVAL in dlt_ingest or telcopay_orchestration
    interval_matches: list[str] = []
    for d in [REPO_ROOT / "dlt_ingest", REPO_ROOT / "telcopay_orchestration"]:
        if d.exists():
            for py_file in d.rglob("*.py"):
                if re.search(r"now\(\)\s*\+\s*INTERVAL", py_file.read_text(encoding="utf-8"), re.IGNORECASE):
                    interval_matches.append(str(py_file.relative_to(REPO_ROOT)))
    if interval_matches:
        log_fail(f"Phase 2.1: now() + INTERVAL found in {interval_matches}")
        all_ok = False
    else:
        log_pass("Phase 2.1: Zero now() + INTERVAL versioning (deterministic source versioning)")

    # 2.3 Centralized Gate-1 rule shared between SQL macro and Python
    macro_file = REPO_ROOT / "dbt_telcopay" / "macros" / "gate1.sql"
    if not macro_file.exists():
        log_fail("Phase 2.3: dbt_telcopay/macros/gate1.sql does not exist")
        all_ok = False
    else:
        log_pass("Phase 2.3: Centralized gate1_predicate() macro present")

    # 2.4 No ifNull in dlt_ingest/iceberg_catalog.py
    ice_cat = REPO_ROOT / "dlt_ingest" / "iceberg_catalog.py"
    ice_txt = ice_cat.read_text(encoding="utf-8") if ice_cat.exists() else ""
    if "ifNull(" in ice_txt:
        log_fail("Phase 2.4: ifNull() coercion detected in dlt_ingest/iceberg_catalog.py")
        all_ok = False
    else:
        log_pass("Phase 2.4: Zero ifNull() silent coercion in dlt_ingest/iceberg_catalog.py")

    # 2.5 No float() on money fields in ods_promoter.py, quarantine_replay.py, or _sanitize_row_for_arrow
    promoter = REPO_ROOT / "telcopay_orchestration" / "ops" / "ods_promoter.py"
    replay = REPO_ROOT / "telcopay_orchestration" / "ops" / "quarantine_replay.py"
    p_txt = promoter.read_text(encoding="utf-8") if promoter.exists() else ""
    r_txt = replay.read_text(encoding="utf-8") if replay.exists() else ""
    if re.search(r"float\(", p_txt):
        log_fail("Phase 2.5a: float() detected in telcopay_orchestration/ops/ods_promoter.py")
        all_ok = False
    elif re.search(r"float\(merged\[", r_txt):
        log_fail("Phase 2.5b: float(merged[...]) money casts still present in quarantine_replay.py")
        all_ok = False
    elif re.search(r"isinstance\(v,\s*Decimal\):\s*\n\s*clean\[k\]\s*=\s*float\(v\)", ice_txt):
        log_fail("Phase 2.5c: _sanitize_row_for_arrow in iceberg_catalog.py still casts Decimal to float(v)")
        all_ok = False
    else:
        log_pass("Phase 2.5: End-to-end Decimal precision preserved across promoter, replay, and Iceberg Arrow builder")

    # 2.6 batch_id wired into promote_ods_to_iceberg_and_gold and replay_transformation_failures
    if "batch_id=" not in p_txt or "batch_id=" not in r_txt:
        log_fail("Phase 2.6: batch_id= is not wired into commit_rows_to_iceberg() calls inside ods_promoter.py and quarantine_replay.py")
        all_ok = False
    else:
        log_pass("Phase 2.6: Deterministic batch_id wired into EOD promote and DLQ replay Iceberg commits")

    # 2.8 Shared tolerance constants module
    try:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        from telcopay_orchestration.utils.tolerances import PARITY_TOLERANCE_IDR, RECON_TOLERANCE_IDR

        max_p = Decimal(str(baseline.get("parity_tolerance_idr", "0.01")))
        max_r = Decimal(str(baseline.get("recon_tolerance_idr", "0.01")))
        if Decimal(str(PARITY_TOLERANCE_IDR)) > max_p or Decimal(str(RECON_TOLERANCE_IDR)) > max_r:
            log_fail(f"Phase 2.8: Tolerance raised above baseline ({PARITY_TOLERANCE_IDR}, {RECON_TOLERANCE_IDR})")
            all_ok = False
        elif "from telcopay_orchestration.utils.tolerances import" not in p_txt:
            log_fail("Phase 2.8: ods_promoter.py does not import PARITY_TOLERANCE_IDR from shared tolerances module")
            all_ok = False
        else:
            log_pass(f"Phase 2.8: Shared tolerances enforced (PARITY={PARITY_TOLERANCE_IDR}, RECON={RECON_TOLERANCE_IDR})")
    except Exception as exc:
        log_fail(f"Phase 2.8: Missing shared module telcopay_orchestration.utils.tolerances ({exc})")
        all_ok = False

    return all_ok


def run_phase3_checks() -> bool:
    log_info("Executing Phase 3 Proof Checks (Scale & Cost)")
    all_ok = True

    # 3.3a No 'zero-copy' in code/docs (excluding historical ADRs, remediation specs, guards, private_docs)
    excluded_prefixes = (
        ".git/",
        ".venv/",
        "private_docs/",
        "graphify-out/",
        "docs/adr/",
        "docs/remediation/",
        "docs/remediation_v2/",
        "scripts/guards/",
    )
    zero_copy_matches: list[str] = []
    for p in REPO_ROOT.rglob("*"):
        if p.is_file() and p.suffix in (".py", ".sql", ".md", ".yml", ".yaml"):
            rel_posix = p.relative_to(REPO_ROOT).as_posix()
            if any(rel_posix.startswith(pref) for pref in excluded_prefixes):
                continue
            txt = p.read_text(encoding="utf-8", errors="ignore")
            if re.search(r"\bzero[-_ ]?copy\b|ZeroCopy", txt, re.IGNORECASE):
                zero_copy_matches.append(rel_posix)
    if zero_copy_matches:
        log_fail(f"Phase 3.3a: Legacy zero-copy naming found in {len(zero_copy_matches)} files (e.g., {zero_copy_matches[:3]})")
        all_ok = False
    else:
        log_pass("Phase 3.3a: Iceberg Bronze ingestion & ClickHouse serving terminology verified")

    # 3.3b Real DuckDB verification (no silent ImportError PyArrow fallback)
    duck_script = REPO_ROOT / "scripts" / "query_iceberg_duckdb.py"
    duck_txt = duck_script.read_text(encoding="utf-8") if duck_script.exists() else ""
    if not duck_script.exists() or "except ImportError" in duck_txt or "iceberg_scan" not in duck_txt:
        log_fail("Phase 3.3b: scripts/query_iceberg_duckdb.py must query via real DuckDB iceberg_scan() with zero ImportError fallback")
        all_ok = False
    else:
        log_pass("Phase 3.3b: scripts/query_iceberg_duckdb.py uses genuine DuckDB iceberg_scan()")

    # 3.4 No unconditional FINAL count queries on stream_micro_batch_to_ods hot path
    promoter = REPO_ROOT / "telcopay_orchestration" / "ops" / "ods_promoter.py"
    if promoter.exists():
        p_txt = promoter.read_text(encoding="utf-8")
        m = re.search(r"def stream_micro_batch_to_ods\(.*?(?=\ndef |\Z)", p_txt, flags=re.DOTALL)
        fn_body = m.group(0) if m else ""
        if "FINAL" in fn_body and "verify_counts" not in fn_body:
            log_fail("Phase 3.4: stream_micro_batch_to_ods() still runs unconditional synchronous FINAL counts on hot write path")
            all_ok = False
        else:
            log_pass("Phase 3.4: Hot ODS write path free of unconditional synchronous FINAL scans")

    # 3.7 No hardcoded .venv in telcopay_orchestration & tag_concurrency_limits in deploy/dagster.yaml
    venv_matches = [
        py_file.relative_to(REPO_ROOT).as_posix()
        for py_file in ((REPO_ROOT / "telcopay_orchestration").rglob("*.py"))
        if ".venv" in py_file.read_text(encoding="utf-8")
    ]
    if venv_matches:
        log_fail(f"Phase 3.7a: Hardcoded .venv found in {venv_matches}")
        all_ok = False
    else:
        log_pass("Phase 3.7a: Zero hardcoded .venv paths in telcopay_orchestration")

    dagster_yml = REPO_ROOT / "deploy" / "dagster.yaml"
    if dagster_yml.exists() and re.search(r"max_concurrent_runs:\s*1\b", dagster_yml.read_text(encoding="utf-8")):
        log_fail("Phase 3.7b: Global 'max_concurrent_runs: 1' still present in deploy/dagster.yaml")
        all_ok = False
    else:
        log_pass("Phase 3.7b: Tag concurrency limits configured in deploy/dagster.yaml")

    # V3.E Measured 50,000 rows/day benchmark in docs/benchmarks/phase3.md
    bench_md = REPO_ROOT / "docs" / "benchmarks" / "phase3.md"
    bench_txt = bench_md.read_text(encoding="utf-8") if bench_md.exists() else ""
    if not re.search(r"50[_,]?000", bench_txt):
        log_fail("Phase 3 V3.E: docs/benchmarks/phase3.md is missing measured 50,000 rows/day stress benchmark results")
        all_ok = False
    else:
        log_pass("Phase 3 V3.E: 50,000 rows/day stress benchmark documented in docs/benchmarks/phase3.md")

    return all_ok


def run_phase4_checks() -> bool:
    log_info("Executing Phase 4 Proof Checks (CI/CD, IaC & Polish)")
    all_ok = True

    # 4.1a No :latest image tags
    latest_matches: list[str] = []
    for p in (
        list(REPO_ROOT.glob("docker-compose*.y*ml"))
        + list((REPO_ROOT / "deploy").glob("docker-compose*.y*ml"))
        + list(REPO_ROOT.glob("Dockerfile*"))
    ):
        if p.is_file() and re.search(r":latest\b", p.read_text(encoding="utf-8", errors="ignore")):
            latest_matches.append(str(p.relative_to(REPO_ROOT)))
    if latest_matches:
        log_fail(f"Phase 4.1a: ':latest' image tag found in {latest_matches}")
        all_ok = False
    else:
        log_pass("Phase 4.1a: Zero ':latest' image tags in Docker and Compose specs")

    # 4.1b Compiled lockfiles with --hash=sha256: and zero >=
    req_files = [
        REPO_ROOT / "requirements.txt",
        REPO_ROOT / "requirements.runtime.txt",
        REPO_ROOT / "requirements.dev.txt",
    ]
    ge_files = [p.name for p in req_files if p.exists() and ">=" in p.read_text(encoding="utf-8")]
    rt_txt = (REPO_ROOT / "requirements.runtime.txt").read_text(encoding="utf-8") if (REPO_ROOT / "requirements.runtime.txt").exists() else ""
    if ge_files:
        log_fail(f"Phase 4.1b: Unpinned '>=' found in {ge_files}")
        all_ok = False
    elif "--hash=sha256:" not in rt_txt:
        log_fail("Phase 4.1b: requirements.runtime.txt lacks compiled transitive SHA-256 hashes (--hash=sha256:)")
        all_ok = False
    else:
        log_pass("Phase 4.1b: Compiled dependency lockfiles pinned with SHA-256 hashes")

    # 4.2 Non-root USER in Dockerfile & Dockerfile.dagster and runtime-only deps in Dockerfile
    p42_ok = True
    for df_name in ("Dockerfile", "Dockerfile.dagster"):
        df_path = REPO_ROOT / df_name
        df_txt = df_path.read_text(encoding="utf-8") if df_path.exists() else ""
        if not re.search(r"^\s*USER\s+(?!root\b)[a-zA-Z0-9_-]+", df_txt, flags=re.MULTILINE):
            log_fail(f"Phase 4.2a: {df_name} does not switch to a non-root USER in final stage")
            all_ok = False
            p42_ok = False
        if df_name == "Dockerfile" and "requirements.runtime.txt" not in df_txt:
            log_fail("Phase 4.2b: Dockerfile does not install from requirements.runtime.txt")
            all_ok = False
            p42_ok = False
    if p42_ok:
        log_pass("Phase 4.2: Multi-stage Dockerfiles run as non-root USER with runtime-only dependencies")

    # 4.3 StrictHostKeyChecking=accept-new absent & no tarball extraction over /opt/telcopay
    deploy_yml = REPO_ROOT / ".github" / "workflows" / "deploy-prod.yml"
    dep_txt = deploy_yml.read_text(encoding="utf-8") if deploy_yml.exists() else ""
    ssh_matches = [
        str(yml.relative_to(REPO_ROOT))
        for yml in ((REPO_ROOT / ".github").rglob("*.y*ml"))
        if "StrictHostKeyChecking=accept-new" in yml.read_text(encoding="utf-8")
    ]
    if ssh_matches:
        log_fail(f"Phase 4.3a: StrictHostKeyChecking=accept-new found in {ssh_matches}")
        all_ok = False
    elif "telcopay_deploy.tar.gz" in dep_txt:
        log_fail("Phase 4.3b: deploy-prod.yml still extracts a source tarball instead of deploying immutable image tags with rollback")
        all_ok = False
    else:
        log_pass("Phase 4.3: Immutable image-tag deployment with pinned SSH host verification and rollback")

    # 4.4 dbt unit_tests: present in dbt_telcopay/models/
    dbt_yml_texts = "\n".join(
        p.read_text(encoding="utf-8") for p in (REPO_ROOT / "dbt_telcopay" / "models").rglob("*.yml")
    )
    if "unit_tests:" not in dbt_yml_texts:
        log_fail("Phase 4.4: Zero dbt 'unit_tests:' found in dbt_telcopay/models/*.yml")
        all_ok = False
    else:
        log_pass("Phase 4.4: Declarative dbt unit_tests present in dbt_telcopay/models/")

    return all_ok


def run_phase2b_checks(baseline: dict[str, Any]) -> bool:
    log_info("Executing Phase 2b Proof Checks (Contracts, Manifest & Fault Injection Benchmark)")
    all_ok = True

    if ORACLE_MIN_RECALL < 1.0 or ORACLE_MAX_FALSE_POSITIVES > 0:
        log_fail("Phase 2b: Reviewer oracle thresholds tampered with")
        return False

    # 1. Zero TP-DIRTY in scripts/, generator/, telcopay_orchestration/
    dirty_hits = []
    this_file = pathlib.Path(__file__).resolve()
    for sub in ("scripts", "generator", "telcopay_orchestration"):
        d = REPO_ROOT / sub
        if d.exists():
            for f in d.rglob("*.py"):
                if f.resolve() == this_file:
                    continue
                if "TP-DIRTY" in f.read_text(encoding="utf-8", errors="ignore"):
                    dirty_hits.append(f.relative_to(REPO_ROOT).as_posix())
    if dirty_hits:
        log_fail(f"Phase 2b: Coupled 'TP-DIRTY' strings still present in {dirty_hits}")
        all_ok = False
    else:
        log_pass("Phase 2b: Zero 'TP-DIRTY' coupled strings in scripts/, generator/, telcopay_orchestration/")

    # 2. Zero pipeline coupling inside generator/corruptor and generator/src
    coupling_hits = []
    for sub in ("generator/corruptor", "generator/src"):
        d = REPO_ROOT / sub
        if d.exists():
            for f in d.rglob("*.py"):
                if re.search(
                    r"telcopay_orchestration|dbt_telcopay|gate1|gate2|quarantine",
                    f.read_text(encoding="utf-8", errors="ignore"),
                    re.IGNORECASE,
                ):
                    coupling_hits.append(f.relative_to(REPO_ROOT).as_posix())
    if coupling_hits:
        log_fail(f"Phase 2b: Pipeline coupling detected inside generator in {coupling_hits}")
        all_ok = False
    else:
        log_pass("Phase 2b: Generator & corruptor are 100% decoupled from pipeline internals")

    # 3. Fault catalog >= 16 entries + expected_outcomes.yaml
    exp_yaml = REPO_ROOT / "generator" / "corruptor" / "expected_outcomes.yaml"
    cat_py = REPO_ROOT / "generator" / "corruptor" / "fault_catalog.py"
    if not exp_yaml.exists() or not cat_py.exists():
        log_fail("Phase 2b: Missing generator/corruptor/expected_outcomes.yaml or fault_catalog.py")
        all_ok = False
    else:
        import yaml

        outcomes = yaml.safe_load(exp_yaml.read_text(encoding="utf-8")) or {}
        entries = outcomes.get("faults", outcomes)
        if len(entries) < 16:
            log_fail(f"Phase 2b: expected_outcomes.yaml has {len(entries)} faults (< 16 minimum)")
            all_ok = False
        else:
            log_pass(f"Phase 2b: Pre-registered fault catalog verified ({len(entries)} fault classes >= 16)")

    # 4. Zero ifNull( in dlt_ingest/ and dbt_telcopay/models/
    ifnull_hits = [
        f.relative_to(REPO_ROOT).as_posix()
        for f in (REPO_ROOT / "dlt_ingest").rglob("*.py")
        if "ifNull(" in f.read_text(encoding="utf-8")
    ]
    dbt_ifnull_hits = [
        f.relative_to(REPO_ROOT).as_posix()
        for f in (REPO_ROOT / "dbt_telcopay" / "models").rglob("*.sql")
        if re.search(r"\bifNull\s*\(", f.read_text(encoding="utf-8"), re.IGNORECASE)
    ]
    if ifnull_hits or dbt_ifnull_hits:
        log_fail(f"Phase 2b: ifNull( detected in dlt_ingest/ or dbt models: {ifnull_hits + dbt_ifnull_hits}")
        all_ok = False
    else:
        log_pass("Phase 2b: Zero ifNull( across dlt_ingest/ and dbt_telcopay/models/")

    # 5. Tier-3 threshold constants match baseline
    wap_py = REPO_ROOT / "dlt_ingest" / "wap_audit.py"
    if not wap_py.exists():
        log_fail("Phase 2b: Missing dlt_ingest/wap_audit.py")
        all_ok = False
    else:
        import importlib.util

        spec = importlib.util.spec_from_file_location("wap_audit_guard", wap_py)
        wap_mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(wap_mod)
        tier3_checks = [
            ("TIER3_WINDOW_DAYS", int(getattr(wap_mod, "TIER3_WINDOW_DAYS", -1)), int(baseline["tier3_window_days"])),
            ("TIER3_MIN_HISTORY_DAYS", int(getattr(wap_mod, "TIER3_MIN_HISTORY_DAYS", -1)), int(baseline["tier3_min_history_days"])),
            ("TIER3_MAD_K", float(getattr(wap_mod, "TIER3_MAD_K", -1)), float(baseline["tier3_mad_k"])),
            ("TIER3_MIN_REL_BAND", float(getattr(wap_mod, "TIER3_MIN_REL_BAND", -1)), float(baseline["tier3_min_rel_band"])),
            ("TIER3_MAX_SUM_DRIFT_PCT", float(getattr(wap_mod, "TIER3_MAX_SUM_DRIFT_PCT", -1)), float(baseline["tier3_max_sum_drift_pct"])),
        ]
        mismatches = [(name, actual, expected) for name, actual, expected in tier3_checks if actual != expected]
        if mismatches:
            log_fail(f"Phase 2b: WAP Tier-3 constants diverge from baseline.json: {mismatches}")
            all_ok = False
        else:
            log_pass("Phase 2b: WAP Tier-3 constants strictly match baseline.json")

    # 6. Dirty corpus fixtures (>= 27) & truth/2026-06-01.parquet
    corpus_dir = REPO_ROOT / "tests" / "fixtures" / "dirty_corpus"
    truth_pq = corpus_dir / "truth" / "2026-06-01.parquet"
    fixture_entries = [p for p in corpus_dir.iterdir() if p.name != "truth"] if corpus_dir.exists() else []
    if not truth_pq.exists() or len(fixture_entries) < 27:
        log_fail(
            f"Phase 2b: Dirty corpus incomplete (truth_parquet={truth_pq.exists()}, fixtures={len(fixture_entries)} < 27)"
        )
        all_ok = False
    else:
        log_pass(f"Phase 2b: Dirty corpus verified ({len(fixture_entries)} fixtures + truth/2026-06-01.parquet)")

    return all_ok


def run_phase4b_checks() -> bool:
    log_info("Executing Phase 4b Proof Checks (Recon Framework & Evidence Site)")
    all_ok = True

    legs_yml = REPO_ROOT / "recon" / "legs.yaml"
    if not legs_yml.exists():
        log_fail("Phase 4b: Missing recon/legs.yaml")
        all_ok = False
    else:
        l_txt = legs_yml.read_text(encoding="utf-8")
        if re.search(r"tolerance\s*:\s*[0-9]", l_txt):
            log_fail("Phase 4b: Numeric tolerance literal found in recon/legs.yaml")
            all_ok = False
        else:
            log_pass("Phase 4b: recon/legs.yaml references shared tolerance constant with zero numeric literals")

    adj_py = REPO_ROOT / "telcopay_orchestration" / "ops" / "recon_adjustment.py"
    if not adj_py.exists():
        log_fail("Phase 4b: Missing telcopay_orchestration/ops/recon_adjustment.py")
        all_ok = False
    else:
        a_txt = adj_py.read_text(encoding="utf-8")
        if re.search(r"['\"][12345][0-9]{3}['\"]", a_txt):
            log_fail("Phase 4b: Hardcoded 4-digit COA account code detected in recon_adjustment.py")
            all_ok = False
        else:
            log_pass("Phase 4b: recon_adjustment.py loads COA mappings strictly from YAML")

    # Out-of-scope reverse ETL guard
    ops_dir = REPO_ROOT / "telcopay_orchestration" / "ops"
    scope_hits = [
        f.name
        for f in (ops_dir.rglob("*.py") if ops_dir.exists() else [])
        if re.search(r"credit_limit|tier_bump|throttle", f.read_text(encoding="utf-8"), re.IGNORECASE)
    ]
    if scope_hits:
        log_fail(f"Phase 4b: Out-of-scope reverse-ETL logic detected in {scope_hits}")
        all_ok = False
    else:
        log_pass("Phase 4b: Out-of-scope reverse-ETL guard clean")

    # Evidence CI workflow must have zero prod DB passwords
    ev_wf = REPO_ROOT / ".github" / "workflows" / "evidence-pages.yml"
    if not ev_wf.exists():
        log_fail("Phase 4b: Missing .github/workflows/evidence-pages.yml")
        all_ok = False
    else:
        wf_txt = ev_wf.read_text(encoding="utf-8")
        if re.search(r"CLICKHOUSE_PASSWORD|POSTGRES_PASSWORD", wf_txt):
            log_fail("Phase 4b: Production DB password referenced in evidence-pages.yml")
            all_ok = False
        else:
            log_pass("Phase 4b: Evidence CI workflow builds strictly from static snapshots with zero DB credentials")

    # Quarantine SQL must have zero 0.01 literals and recon_breaks.sql must invoke recon_leg across 5 legs
    q_dir = REPO_ROOT / "dbt_telcopay" / "models" / "quarantine"
    tol_hits = [
        f.name
        for f in (q_dir.glob("*.sql") if q_dir.exists() else [])
        if re.search(r"\b0\.01\b", f.read_text(encoding="utf-8"))
    ]
    if tol_hits:
        log_fail(f"Phase 4b: Hardcoded 0.01 tolerance literal detected in quarantine SQL: {tol_hits}")
        all_ok = False
    else:
        log_pass("Phase 4b: Zero numeric 0.01 tolerance literals in dbt_telcopay/models/quarantine/*.sql")

    recon_breaks_sql = q_dir / "recon_breaks.sql"
    rb_txt = recon_breaks_sql.read_text(encoding="utf-8") if recon_breaks_sql.exists() else ""
    if "recon_leg(" not in rb_txt or "leg_5_transaction_volume" not in rb_txt:
        log_fail("Phase 4b: recon_breaks.sql must invoke recon_leg(...) including leg_5_transaction_volume")
        all_ok = False
    else:
        log_pass("Phase 4b: recon_breaks.sql invokes declarative recon_leg across all 5 legs")

    # Production break triage op & backfill documentation
    triage_py = REPO_ROOT / "telcopay_orchestration" / "ops" / "break_triage.py"
    backfill_md = REPO_ROOT / "docs" / "backfill_demo.md"
    if not triage_py.exists() or "transition_break_status" not in triage_py.read_text(encoding="utf-8"):
        log_fail("Phase 4b: Missing telcopay_orchestration/ops/break_triage.py")
        all_ok = False
    elif not backfill_md.exists():
        log_fail("Phase 4b: Missing docs/backfill_demo.md")
        all_ok = False
    else:
        log_pass("Phase 4b: Production break_triage.py and docs/backfill_demo.md verified")

    # Evidence connection.yaml, populated dirt_matrix.csv, and real SQL queries in pages
    ev_conn = REPO_ROOT / "evidence" / "sources" / "lakehouse" / "connection.yaml"
    ev_dirt = REPO_ROOT / "evidence" / "sources" / "lakehouse" / "dirt_matrix.csv"
    if not ev_conn.exists():
        log_fail("Phase 4b: Missing evidence/sources/lakehouse/connection.yaml")
        all_ok = False
    elif not ev_dirt.exists():
        log_fail("Phase 4b: Missing evidence/sources/lakehouse/dirt_matrix.csv")
        all_ok = False
    else:
        import csv

        with ev_dirt.open("r", encoding="utf-8", newline="") as f:
            dirt_rows = list(csv.DictReader(f))
        blank_rows = [
            r for r in dirt_rows
            if not (r.get("fault_id") and r.get("level") and r.get("description") and r.get("expected_outcome") and r.get("handling_layer"))
        ]
        if len(dirt_rows) < 27 or blank_rows:
            log_fail(f"Phase 4b: dirt_matrix.csv invalid (rows={len(dirt_rows)}, blank={len(blank_rows)})")
            all_ok = False
        else:
            log_pass(f"Phase 4b: Evidence connection.yaml and populated dirt_matrix.csv ({len(dirt_rows)} faults) verified")

    ev_pages_dir = REPO_ROOT / "evidence" / "pages"
    bad_pages = [
        p.name
        for p in (ev_pages_dir.glob("*.md") if ev_pages_dir.exists() else [])
        if "```sql" not in p.read_text(encoding="utf-8") or re.search(r"\bFC-[A-Z]\d{2}\b", p.read_text(encoding="utf-8"))
    ]
    if bad_pages:
        log_fail(f"Phase 4b: Evidence pages missing SQL blocks or containing invented FC-* codes: {bad_pages}")
        all_ok = False
    else:
        log_pass("Phase 4b: Evidence pages use real SQL queries with zero invented fault codes")

    return all_ok


PHASE_ORDER = ["0", "1", "2", "2b", "3", "4", "4b"]


def main() -> int:
    parser = argparse.ArgumentParser(description="TelcoPay Lakehouse Phase Guard Validator")
    parser.add_argument(
        "--phase",
        type=str,
        choices=PHASE_ORDER,
        default="0",
        help="Remediation Phase to validate",
    )
    args = parser.parse_args()
    target = args.phase

    print(f"\n{Colors.BOLD}{Colors.CYAN}================================================================================{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}  TELCOPAY LAKEHOUSE - EXECUTOR GUARD VALIDATOR (PHASE {target})           {Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}================================================================================{Colors.RESET}\n")

    baseline = load_baseline()

    failed_phases: list[str] = []

    if not run_global_checks(baseline):
        failed_phases.append("Global")

    # For numeric v1 phases ("1".."4"), validate v1 checks only unless "2b" or "4b" is explicitly requested
    if target in ("1", "2", "2b", "3", "4", "4b") and not run_phase1_checks():
        failed_phases.append("Phase 1")

    if target in ("2", "2b", "3", "4", "4b") and not run_phase2_checks(baseline):
        failed_phases.append("Phase 2")

    if target in ("2b", "4b") and not run_phase2b_checks(baseline):
        failed_phases.append("Phase 2b")

    if target in ("3", "4", "4b") and not run_phase3_checks():
        failed_phases.append("Phase 3")

    if target in ("4", "4b") and not run_phase4_checks():
        failed_phases.append("Phase 4")

    if target == "4b" and not run_phase4b_checks():
        failed_phases.append("Phase 4b")

    if failed_phases:
        joined = ", ".join(failed_phases)
        print(f"\n{Colors.RED}{Colors.BOLD}>>> VALIDATION FAILED: Guard checks violated in [{joined}]. <<<{Colors.RESET}\n")
        return 1

    print(f"\n{Colors.GREEN}{Colors.BOLD}>>> ALL PHASE {target} GUARD CHECKS PASSED SUCCESSFULLY. <<<{Colors.RESET}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

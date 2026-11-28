"""
tests/test_cloud_e2_medium_readiness.py
=======================================
Unit & Integration Tests for Phase 12: Cloud e2-medium Hardening & Resource Allocation.

Verifies:
  1. Terraform compute.tf upgrades to e2-medium (4GB RAM) and 25GB pd-balanced disk.
  2. Production Docker Compose memory budget sums to <= 4,030 MB.
  3. ClickHouse server and query memory guards comply with e2-medium constraints.
  4. Guardrail G-01 (threads: 1) enforced across all dbt profiles.
  5. Live containers have zero OOMKilled events.
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import xml.etree.ElementTree as ET

import pytest
import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_terraform_compute_specs_e2_medium():
    compute_tf = REPO_ROOT / "terraform" / "compute.tf"
    assert compute_tf.exists(), "terraform/compute.tf must exist"
    content = compute_tf.read_text(encoding="utf-8")

    assert 'machine_type = "e2-medium"' in content, "Terraform instance must be e2-medium"
    assert any(
        t in content
        for t in (
            'type        = "pd-standard"',
            'type = "pd-standard"',
            'type        = "pd-balanced"',
            'type = "pd-balanced"',
        )
    ), "Data disk must be pd-standard or pd-balanced"
    disk_match = re.search(r'size\s*=\s*(2[5-9]|[3-9][0-9])', content)
    assert disk_match is not None, "Persistent disk size must be >= 25 GB"


def test_docker_compose_prod_memory_budget_within_4030m():
    compose_prod = REPO_ROOT / "deploy" / "docker-compose.prod.yml"
    assert compose_prod.exists(), "deploy/docker-compose.prod.yml must exist"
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

    total_mb = sum(service_limits.values())
    assert total_mb <= 4030, f"Total container memory limits ({total_mb} MB) must not exceed 4,030 MB"
    assert total_mb >= 3000, f"Total container memory limits ({total_mb} MB) under-allocated"
    assert service_limits.get("clickhouse-server") == 1400, "ClickHouse must be capped at 1,400 MB"
    assert service_limits.get("dagster-daemon") == 1150, "Dagster daemon must be capped at 1,150 MB"
    assert service_limits.get("dagster-webserver") == 350, "Dagster webserver must be capped at 350 MB"
    assert service_limits.get("dagster-postgres") == 600, "Consolidated Postgres must be capped at 600 MB"


def test_clickhouse_memory_guards_within_e2_medium():
    mem_guard_xml = REPO_ROOT / "deploy" / "clickhouse_config" / "memory_guard.xml"
    assert mem_guard_xml.exists(), "memory_guard.xml must exist"
    tree = ET.parse(str(mem_guard_xml))
    root = tree.getroot()

    max_server_mem = int(root.findtext("max_server_memory_usage", "0"))
    mem_ratio = float(root.findtext("max_server_memory_usage_to_ram_ratio", "0"))

    assert max_server_mem <= 1665000000, "max_server_memory_usage must be <= 1.665 GB (90% of 1850 MB)"
    assert mem_ratio <= 0.90, "max_server_memory_usage_to_ram_ratio must be <= 0.90"

    user_guard_xml = REPO_ROOT / "deploy" / "clickhouse_config" / "user_memory_guard.xml"
    assert user_guard_xml.exists(), "user_memory_guard.xml must exist"
    u_tree = ET.parse(str(user_guard_xml))
    u_root = u_tree.getroot()
    default_profile = u_root.find(".//default")
    assert default_profile is not None, "user_memory_guard.xml must have <default> profile"

    max_mem = int(default_profile.findtext("max_memory_usage", "0"))
    spill_group_by = int(default_profile.findtext("max_bytes_before_external_group_by", "0"))
    assert max_mem <= 1200000000, "Per-query max_memory_usage must be <= 1.2 GB"
    assert spill_group_by <= 600000000, "External group by spill threshold must be <= 600 MB"


def test_dbt_profiles_strictly_single_threaded():
    profiles_yml = REPO_ROOT / "dbt_telcopay" / "profiles.yml"
    assert profiles_yml.exists(), "dbt_telcopay/profiles.yml must exist"
    content = profiles_yml.read_text(encoding="utf-8")

    threads = re.findall(r'threads:\s*([0-9]+)', content)
    assert len(threads) >= 4, "Must configure multiple dbt profile targets"
    multi_threaded = [int(t) for t in threads if int(t) > 1]
    assert len(multi_threaded) == 0, f"Guardrail G-01 violated: found multi-threaded targets {multi_threaded}"


def test_live_containers_zero_oom_killed():
    try:
        ps_out = subprocess.check_output(["docker", "ps", "-q"], text=True).strip()
        if not ps_out:
            pytest.skip("Docker daemon or containers not currently running")
        container_ids = ps_out.split()
        inspect_out = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.Name}}: OOMKilled={{.State.OOMKilled}} Status={{.State.Status}}", *container_ids],
            text=True
        ).strip().splitlines()

        for line in inspect_out:
            assert "OOMKilled=false" in line, f"Container was OOM killed: {line}"
            assert "Status=running" in line, f"Container is not running: {line}"
    except (subprocess.SubprocessError, FileNotFoundError):
        pytest.skip("Docker CLI not available")

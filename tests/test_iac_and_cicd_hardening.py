"""
tests/test_iac_and_cicd_hardening.py
======================================
Unit tests verifying CI/CD, IaC & Operational Security hardening:
- Pinned container & base image versions (zero :latest tags).
- Host key pinning in deployment workflows (StrictHostKeyChecking=yes).
- Terraform remote state backend template and least-privilege storage IAM.
- ClickHouse Named Collections without plaintext credential leakage in system.query_log.
- Host initialization startup script GPG verification and bootstrap.done sentinel.
- Operational runbooks and README Known Limitations documentation.
- End-to-end CI pipeline with circuit breaker trip verification.
"""

from __future__ import annotations

import os
import pathlib
import re
import xml.etree.ElementTree as ET

import clickhouse_connect

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_no_latest_image_tags():
    """Verify no unpinned ':latest' image tags exist in compose files or dockerfiles."""
    compose_and_dockerfiles = (
        list(REPO_ROOT.glob("docker-compose*.y*ml"))
        + list((REPO_ROOT / "deploy").glob("docker-compose*.y*ml"))
        + list(REPO_ROOT.glob("Dockerfile*"))
    )

    violations = []
    for f in compose_and_dockerfiles:
        if f.is_file():
            text = f.read_text(encoding="utf-8", errors="ignore")
            matches = re.findall(r"image:\s*([^\s:]+:latest)\b", text)
            if matches:
                violations.append(f"{f.name}: {matches}")

    assert not violations, f"Found unpinned ':latest' tags in: {violations}"


def test_ssh_host_key_pinning_in_cd():
    """Verify deploy workflow enforces StrictHostKeyChecking=yes, forbids accept-new, uses immutable GHCR images and rollback."""
    deploy_yml = REPO_ROOT / ".github" / "workflows" / "deploy-prod.yml"
    assert deploy_yml.exists(), "deploy-prod.yml must exist"

    content = deploy_yml.read_text(encoding="utf-8")
    assert "StrictHostKeyChecking=accept-new" not in content, (
        "StrictHostKeyChecking=accept-new found in deploy-prod.yml"
    )
    assert "StrictHostKeyChecking=yes" in content, (
        "StrictHostKeyChecking=yes must be enforced in deploy-prod.yml"
    )
    assert "ssh-keyscan" not in content, (
        "Unverified TOFU ssh-keyscan fallback detected in deploy-prod.yml"
    )
    assert "telcopay_deploy.tar.gz" not in content, (
        "Source tarball extraction found; immutable images must be deployed"
    )
    assert "PREV_IMAGE_TAG" in content, (
        "PREV_IMAGE_TAG rollback logic missing from deploy-prod.yml"
    )
    assert "ghcr.io" in content, (
        "GHCR image deployment missing from deploy-prod.yml"
    )


def test_terraform_backend_template_and_iam():
    """Verify backend.tf.example exists and storage.tf enforces least-privilege objectUser."""
    backend_example = REPO_ROOT / "terraform" / "backend.tf.example"
    assert backend_example.exists(), "terraform/backend.tf.example must exist"
    backend_txt = backend_example.read_text(encoding="utf-8")
    assert 'backend "gcs"' in backend_txt, "backend.tf.example must configure GCS backend"

    storage_tf = REPO_ROOT / "terraform" / "storage.tf"
    assert storage_tf.exists(), "terraform/storage.tf must exist"
    storage_txt = storage_tf.read_text(encoding="utf-8")
    assert "roles/storage.objectUser" in storage_txt, (
        "Bucket IAM must use least-privilege roles/storage.objectUser"
    )
    assert "roles/storage.objectAdmin" not in storage_txt, (
        "Overly permissive roles/storage.objectAdmin must be removed"
    )
    assert "google_storage_hmac_key" in storage_txt, (
        "HMAC key resource must be preserved for ClickHouse S3-Interop"
    )

    compute_tf = REPO_ROOT / "terraform" / "compute.tf"
    compute_txt = compute_tf.read_text(encoding="utf-8")
    assert "access_config" in compute_txt, (
        "Ephemeral Public IP (access_config) must be preserved for $0.00/hr idle cost"
    )


def test_clickhouse_named_collections_and_no_leak_query_log():
    """Verify named_collections.xml exists, is valid XML, and does not leak credentials in query_log."""
    config_xml = REPO_ROOT / "deploy" / "clickhouse_config" / "named_collections.xml"
    assert config_xml.exists(), "named_collections.xml must exist"

    tree = ET.parse(config_xml)
    root = tree.getroot()
    lakehouse_s3 = root.find(".//named_collections/lakehouse_s3")
    assert lakehouse_s3 is not None, "named collection lakehouse_s3 must be defined"

    from ledger.config import _require_or_local_default

    # Verify ClickHouse connection and named collections visibility
    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=_require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse"),
    )
    cols = client.query("SELECT name FROM system.named_collections").result_rows
    col_names = [r[0] for r in cols]
    assert "lakehouse_s3" in col_names, f"lakehouse_s3 not in active collections: {col_names}"

    # Verify query using named collection leaves zero credentials in query_log
    client.command(
        "EXPLAIN SYNTAX SELECT 1 FROM s3(lakehouse_s3, url = 'http://minio:9000/bucket/test.parquet', structure = 'x UInt8', format = 'Parquet')"
    )
    recent_queries = client.query(
        "SELECT query FROM system.query_log WHERE query LIKE '%s3(lakehouse_s3%' ORDER BY event_time DESC LIMIT 1"
    ).result_rows
    if recent_queries:
        logged_q = recent_queries[0][0]
        assert "minioadmin" not in logged_q, f"Credentials leaked in query log: {logged_q}"


def test_startup_script_gpg_and_bootstrap_sentinel():
    """Verify startup.sh checks GPG fingerprint and marks /var/lib/telcopay/bootstrap.done."""
    startup_sh = REPO_ROOT / "terraform" / "scripts" / "startup.sh"
    assert startup_sh.exists(), "startup.sh must exist"
    content = startup_sh.read_text(encoding="utf-8")

    assert "gpg --dry-run" in content or "import-show" in content, (
        "Docker GPG key verification check missing from startup.sh"
    )
    assert "/var/lib/telcopay/bootstrap.done" in content, (
        "bootstrap.done sentinel marker missing from startup.sh"
    )


def test_operational_runbooks_exist():
    """Verify the 3 required operational runbooks exist and contain standard procedures."""
    runbooks = [
        "docs/runbooks/quarantine_replay.md",
        "docs/runbooks/circuit_breaker_triage.md",
        "docs/runbooks/key_rotation.md",
    ]
    for rb in runbooks:
        path = REPO_ROOT / rb
        assert path.exists(), f"Runbook {rb} must exist"
        txt = path.read_text(encoding="utf-8")
        assert len(txt) > 300, f"Runbook {rb} is too short"


def test_readme_known_limitations_section():
    """Verify README contains Known Limitations & Trade-Offs section."""
    readme = REPO_ROOT / "README.md"
    assert readme.exists(), "README.md must exist"
    content = readme.read_text(encoding="utf-8")
    assert "Known Limitations & Trade-Offs" in content, (
        "README.md must contain 'Known Limitations & Trade-Offs' section"
    )
    assert "e2-medium" in content, "README.md must document e2-medium hardware ceiling"
    assert "threads: 1" in content or "threads=1" in content or "--threads 1" in content, (
        "README.md must document single-threaded dbt constraint"
    )


def test_ci_pipeline_configuration():
    """Verify ci.yml contains e2e job, single-threaded dbt, and circuit breaker trip verification."""
    ci_yml = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_yml.exists(), ".github/workflows/ci.yml must exist"
    content = ci_yml.read_text(encoding="utf-8")

    assert "e2e:" in content, "ci.yml must contain e2e job"
    assert "migrate_ledger.py" in content, "ci.yml must invoke migrate_ledger.py"
    assert "PRICE_MISMATCH" in content, "ci.yml must test PRICE_MISMATCH anomaly"
    assert "--threads 1" in content, "ci.yml must enforce single-threaded dbt"
    assert "validate.py --phase 4" in content, "ci.yml must validate Phase 4 guards"

"""
tests/test_dagster_lineage_and_segmentation.py
=============================================
Validates Doc 16: Dagster & dbt Multi-Source Lineage Wiring and 6-Zone Graph Segmentation.
Test cases:
  - TC-16-01: test_dbt_manifest_declares_all_five_sources
  - TC-16-02: test_staging_models_depend_on_bronze_sources
  - TC-16-03: test_translator_maps_all_sources_to_bronze_asset_keys
  - TC-16-04: test_dagster_definitions_six_zone_group_segmentation
  - TC-16-05: test_counterparty_audit_models_and_checks_wired
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest

dagster = pytest.importorskip("dagster")
if hasattr(dagster, "_mock_name") or "Mock" in str(type(dagster)) or not hasattr(dagster, "Definitions"):
    pytest.skip("Real dagster package required for lineage and segmentation tests", allow_module_level=True)
AssetKey = dagster.AssetKey

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = REPO_ROOT / "dbt_telcopay"
MANIFEST_PATH = DBT_DIR / "target" / "manifest.json"


@pytest.fixture(scope="module")
def dbt_manifest():
    """Compiles dbt if manifest.json is missing or stale, then parses it."""
    if not MANIFEST_PATH.exists():
        res = subprocess.run(
            [
                sys.executable,
                "-m",
                "dbt.cli.main",
                "compile",
                "--project-dir",
                str(DBT_DIR),
                "--profiles-dir",
                str(DBT_DIR),
            ],
            cwd=DBT_DIR,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"dbt compile failed:\n{res.stderr}\n{res.stdout}"

    with open(MANIFEST_PATH, encoding="utf-8") as f:
        return json.load(f)


def test_dbt_manifest_declares_all_five_sources(dbt_manifest):
    """TC-16-01: Manifest must contain all 5 sources and lookup tables under raw."""
    sources = dbt_manifest.get("sources", {})
    source_names = {s.split(".")[-1] for s in sources.keys() if ".raw." in s}

    expected_sources = {
        "transactions",            # Source 1 (OLTP CDC)
        "ledger_postings",         # Source 1 (Ledger CDC)
        "master_products",         # Source 2 (Master API)
        "biller_settlement",       # Source 3 (CoreTelco Biller SFTP)
        "bank_mutations",          # Source 4 (BNV & FCSB Bank CSV)
        "voucherhub_transactions", # Source 5 (VoucherHub CSV)
        "catalog_products",        # Lookups
    }

    missing = expected_sources - source_names
    assert not missing, f"Missing raw sources in dbt manifest: {missing}"


def test_staging_models_depend_on_bronze_sources(dbt_manifest):
    """TC-16-02: Staging views must have explicit upstream dependencies to their bronze sources."""
    nodes = dbt_manifest.get("nodes", {})

    expected_edges = {
        "model.dbt_telcopay.stg_transactions": "source.dbt_telcopay.raw.transactions",
        "model.dbt_telcopay.stg_ledger_postings": "source.dbt_telcopay.raw.ledger_postings",
        "model.dbt_telcopay.stg_biller_settlement": "source.dbt_telcopay.raw.biller_settlement",
        "model.dbt_telcopay.stg_bank_mutations": "source.dbt_telcopay.raw.bank_mutations",
        "model.dbt_telcopay.stg_voucherhub_transactions": "source.dbt_telcopay.raw.voucherhub_transactions",
    }

    for model_id, expected_source_node in expected_edges.items():
        assert model_id in nodes, f"Staging model {model_id} not found in dbt manifest."
        deps = nodes[model_id].get("depends_on", {}).get("nodes", [])
        assert expected_source_node in deps, (
            f"Model {model_id} does not depend on {expected_source_node}. Found dependencies: {deps}"
        )


def test_translator_maps_all_sources_to_bronze_asset_keys():
    """TC-16-03: TelcoPayDbtTranslator must map all 5 sources to their Dagster Zone 1 AssetKeys."""
    from telcopay_orchestration.assets.dbt import TelcoPayDbtTranslator

    translator = TelcoPayDbtTranslator()

    mappings = {
        "transactions": AssetKey(["source_1_telcopay_oltp_cdc"]),
        "ledger_postings": AssetKey(["source_1_ledger_postings_cdc"]),
        "master_products": AssetKey(["source_2_master_api_sync"]),
        "master_partners": AssetKey(["source_2_master_api_sync"]),
        "master_partner_contracts": AssetKey(["source_2_master_api_sync"]),
        "biller_settlement": AssetKey(["source_3_coretelco_biller_sftp"]),
        "bank_mutations": AssetKey(["source_4_bank_mutations_bnv_fcsb"]),
        "voucherhub_transactions": AssetKey(["source_5_voucherhub_csv"]),
        "catalog_products": AssetKey(["telcopay_bronze_lookups"]),
        "partner_tiers": AssetKey(["telcopay_bronze_lookups"]),
    }

    for src_name, expected_key in mappings.items():
        props = {"resource_type": "source", "name": src_name}
        actual_key = translator.get_asset_key(props)
        assert actual_key == expected_key, f"Failed mapping for {src_name}: got {actual_key}, expected {expected_key}"


def test_dagster_definitions_six_zone_group_segmentation():
    """TC-16-04: Dagster definitions must segment all operational assets into the 6 canonical zones."""
    from telcopay_orchestration import defs

    canonical_groups = {
        "1_ingestion",
        "2_bronze_staging",
        "3_silver_cleansing",
        "4_quarantine_dlq",
        "5_gold_marts",
        "6_reconciliation_audit",
    }

    all_asset_groups = {k: g for a in defs.assets for k, g in a.group_names_by_key.items()}
    assert len(all_asset_groups) >= 22, f"Expected at least 22 assets, found {len(all_asset_groups)}"

    for key, group_name in all_asset_groups.items():
        if group_name == "upstream_simulation":
            continue

        assert group_name is not None, f"Asset {key} has None group_name"
        assert group_name != "default", (
            f"Asset {key} was left in unsegmented 'default' group! Expected one of {canonical_groups}"
        )
        assert group_name in canonical_groups, (
            f"Asset {key} has unexpected group {group_name}. Expected one of {canonical_groups}"
        )


def test_counterparty_audit_models_and_checks_wired(dbt_manifest):
    """TC-16-05: 5-Leg EOD Reconciliation models and asset checks must be wired."""
    from telcopay_orchestration import defs

    nodes = dbt_manifest.get("nodes", {})

    eod_recon_id = "model.dbt_telcopay.audit_eod_reconciliation"
    assert eod_recon_id in nodes, "audit_eod_reconciliation not found in dbt manifest"
    eod_deps = nodes[eod_recon_id].get("depends_on", {}).get("nodes", [])
    assert "model.dbt_telcopay.stg_biller_settlement" in eod_deps
    assert "model.dbt_telcopay.stg_bank_mutations" in eod_deps
    assert "model.dbt_telcopay.stg_ledger_postings" in eod_deps
    assert "model.dbt_telcopay.gold_daily_revenue" in eod_deps

    expected_checks = {
        "quarantine_rate_check",
        "revenue_integrity_check",
        "organization_code_non_null_check",
        "five_leg_reconciliation_check",
    }

    all_checks = {ck.name for c in defs.asset_checks for ck in c.check_keys}
    missing_checks = expected_checks - all_checks
    assert not missing_checks, f"Missing asset checks: {missing_checks}"

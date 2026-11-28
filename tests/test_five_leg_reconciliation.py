"""
Phase 3 Verification Suite: 5-Leg End-of-Day Financial Reconciliation
(`audit_eod_reconciliation`, `audit_eod_latest`, `gold_reconciliation_summary`)
and Cross-System Anomaly Detection (`MISSING_IN_BILLER`, `PRICE_MISMATCH`).
"""

from __future__ import annotations

import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

from scripts.seed_multi_source import (
    execute_clickhouse_sql,
    insert_clickhouse_json_rows,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt_telcopay"


def _query_ch_json(sql: str) -> list[dict]:
    raw_out = execute_clickhouse_sql(f"{sql}\nFORMAT JSONEachRow")
    if not raw_out:
        return []
    return [json.loads(line) for line in raw_out.splitlines() if line.strip()]


def _run_dbt_models(select_expr: str) -> None:
    venv_dbt = REPO_ROOT / ".venv" / "Scripts" / "dbt.exe"
    cmd = (
        [str(venv_dbt), "run", "--profiles-dir", ".", "--threads", "1", "--select", select_expr]
        if venv_dbt.exists()
        else [sys.executable, "-m", "dbt.cli.main", "run", "--profiles-dir", ".", "--threads", "1", "--select", select_expr]
    )
    res = subprocess.run(cmd, cwd=str(DBT_DIR), capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"dbt run failed ({res.returncode}):\n{res.stdout}\n{res.stderr}")


def test_clean_mode_five_leg_reconciled_zero_variance() -> None:
    """
    Verifies that under `anomaly_mode='NONE'`, all 3 settlement dates achieve
    `recon_status == 'RECONCILED'` with `0.00 IDR` across all 4 cross-system variance vectors.
    """
    rows = _query_ch_json(
        """
        SELECT
            toString(settlement_date) AS settlement_date,
            recon_status,
            leg1_ledger_revenue_idr,
            leg2_gold_revenue_idr,
            leg2_gold_cogs_hpp_idr,
            leg3_biller_deducted_hpp_idr,
            leg1_ledger_net_cash_idr,
            leg4_bank_net_cash_idr,
            leg4_bank_biller_replenish_db_idr,
            leg5_confirmed_biller_topup_idr,
            variance_ledger_vs_gold_rev_idr,
            variance_gold_vs_biller_hpp_idr,
            variance_ledger_vs_bank_cash_idr,
            variance_bank_vs_biller_topup_idr
        FROM quarantine.audit_eod_latest
        ORDER BY settlement_date
        """
    )
    assert len(rows) == 3, f"Expected 3 reconciled settlement days, got {len(rows)}"

    for r in rows:
        assert r["recon_status"] == "RECONCILED", f"Day {r['settlement_date']} failed recon: {r}"
        assert Decimal(str(r["variance_ledger_vs_gold_rev_idr"])) == Decimal("0.00")
        assert Decimal(str(r["variance_gold_vs_biller_hpp_idr"])) == Decimal("0.00")
        assert Decimal(str(r["variance_ledger_vs_bank_cash_idr"])) == Decimal("0.00")
        assert Decimal(str(r["variance_bank_vs_biller_topup_idr"])) == Decimal("0.00")
        assert Decimal(str(r["leg1_ledger_revenue_idr"])) > Decimal("0.00")
        assert Decimal(str(r["leg3_biller_deducted_hpp_idr"])) > Decimal("0.00")


def test_anomaly_injection_triggers_critical_variance_and_heals() -> None:
    """
    Proves that:
      1. Dropping a Biller settlement row (`MISSING_IN_BILLER`) triggers `CRITICAL_VARIANCE`
         with `variance_gold_vs_biller_hpp_idr > 0`.
      2. Inflating Biller HPP (`PRICE_MISMATCH`) triggers `CRITICAL_VARIANCE`
         with `variance_gold_vs_biller_hpp_idr < 0`.
      3. Restoring the clean Biller settlement data returns `audit_eod_latest` to `RECONCILED`
         while `audit_eod_reconciliation` retains the append-only historical audit log.
    """
    baseline_biller = _query_ch_json(
        """
        SELECT
            b.settlement_id AS settlement_id,
            toString(b.settlement_date) AS settlement_date,
            b.tx_id AS tx_id,
            b.biller_serial_number AS biller_serial_number,
            b.msisdn AS msisdn,
            b.sku_code AS sku_code,
            b.biller_status AS biller_status,
            b.wholesale_deducted_idr AS wholesale_deducted_idr,
            toString(b.biller_timestamp) AS biller_timestamp
        FROM raw.biller_settlement b
        WHERE b.settlement_date = toDate('2026-06-03')
        ORDER BY b.settlement_id
        """
    )
    assert len(baseline_biller) > 5

    try:
        # 1. Inject MISSING_IN_BILLER on 2026-06-03 (drop first 3 rows)
        execute_clickhouse_sql(
            "ALTER TABLE raw.biller_settlement DELETE WHERE settlement_date = toDate('2026-06-03') SETTINGS mutations_sync = 1"
        )
        insert_clickhouse_json_rows("raw.biller_settlement", baseline_biller[3:])
        _run_dbt_models("stg_biller_settlement audit_eod_reconciliation audit_eod_latest")

        missing_check = _query_ch_json(
            """
            SELECT recon_status, variance_gold_vs_biller_hpp_idr, variance_gold_vs_biller_tx_count
            FROM quarantine.audit_eod_latest
            WHERE settlement_date = toDate('2026-06-03')
            """
        )[0]
        assert missing_check["recon_status"] == "CRITICAL_VARIANCE"
        assert Decimal(str(missing_check["variance_gold_vs_biller_hpp_idr"])) > Decimal("0.00")
        assert int(missing_check["variance_gold_vs_biller_tx_count"]) == 3

        # 2. Inject PRICE_MISMATCH on 2026-06-03 (+500 IDR on first 2 rows)
        execute_clickhouse_sql(
            "ALTER TABLE raw.biller_settlement DELETE WHERE settlement_date = toDate('2026-06-03') SETTINGS mutations_sync = 1"
        )
        inflated_biller = [dict(r) for r in baseline_biller]
        for idx in range(2):
            inflated_biller[idx]["wholesale_deducted_idr"] = float(
                Decimal(str(inflated_biller[idx]["wholesale_deducted_idr"])) + Decimal("500.00")
            )
        insert_clickhouse_json_rows("raw.biller_settlement", inflated_biller)
        _run_dbt_models("stg_biller_settlement audit_eod_reconciliation audit_eod_latest")

        mismatch_check = _query_ch_json(
            """
            SELECT recon_status, variance_gold_vs_biller_hpp_idr
            FROM quarantine.audit_eod_latest
            WHERE settlement_date = toDate('2026-06-03')
            """
        )[0]
        assert mismatch_check["recon_status"] == "CRITICAL_VARIANCE"
        assert Decimal(str(mismatch_check["variance_gold_vs_biller_hpp_idr"])) == Decimal("-1000.00")

    finally:
        # 3. Restore clean baseline and re-run reconciliation
        execute_clickhouse_sql(
            "ALTER TABLE raw.biller_settlement DELETE WHERE settlement_date = toDate('2026-06-03') SETTINGS mutations_sync = 1"
        )
        insert_clickhouse_json_rows("raw.biller_settlement", baseline_biller)
        _run_dbt_models("stg_biller_settlement audit_eod_reconciliation audit_eod_latest gold_reconciliation_summary")

    healed_check = _query_ch_json(
        """
        SELECT recon_status, variance_gold_vs_biller_hpp_idr
        FROM quarantine.audit_eod_latest
        WHERE settlement_date = toDate('2026-06-03')
        """
    )[0]
    assert healed_check["recon_status"] == "RECONCILED"
    assert Decimal(str(healed_check["variance_gold_vs_biller_hpp_idr"])) == Decimal("0.00")

    # Verify append-only history in audit_eod_reconciliation has multiple audit entries for 2026-06-03
    history_count = int(
        execute_clickhouse_sql(
            "SELECT count() FROM quarantine.audit_eod_reconciliation WHERE settlement_date = toDate('2026-06-03')"
        )
    )
    assert history_count >= 4

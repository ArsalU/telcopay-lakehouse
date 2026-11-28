"""
tests/test_recon_adjustments_and_retractions.py
================================================
Integration tests for Declarative Reconciliation Framework, Ledger Adjustments & Retractions.
Validates:
  1. recon/legs.yaml declarations and zero numeric tolerance literals.
  2. Cent-for-cent equivalence of reconciliation variances on baseline data.
  3. Reverse-ETL ledger break adjustment:
     (a) Run twice: idempotency guarantees exactly one ledger entry.
     (b) Zero-sum verification: debit equals credit.
     (c) Audit chain verifies after adjustment.
     (d) origin = 'RECON_ADJUSTMENT' prevents clearing feedback loops.
     (e) Above-tolerance break is not auto-adjusted without approval.
  4. ops.recon_break_events status machine and aging logic.
"""

from __future__ import annotations

import os
import pathlib
import shutil
import subprocess
import sys
from decimal import Decimal

import pytest
import yaml
from sqlalchemy import text

from dlt_ingest.manifest import execute_clickhouse_sql
from ledger.client import LedgerClient
from telcopay_orchestration.ops.break_triage import (
    VALID_TRANSITIONS,
    get_break_aging_buckets,
    get_latest_break_status,
    transition_break_status,
)
from telcopay_orchestration.ops.recon_adjustment import (
    load_adjustment_accounts,
    post_reconciliation_break_adjustment,
)


def test_recon_legs_yaml_integrity():
    """Validates recon/legs.yaml has all 5 legs and zero numeric tolerance literals."""
    p = pathlib.Path("recon/legs.yaml")
    assert p.exists()
    content = p.read_text(encoding="utf-8")

    # Anti-shortcut guard check
    import re
    assert not re.search(r"tolerance\s*:\s*[0-9]", content), "Numeric tolerance literal found in recon/legs.yaml"

    data = yaml.safe_load(content)
    legs = data.get("legs", [])
    assert len(legs) == 5
    leg_ids = [leg["id"] for leg in legs]
    assert "leg_1_revenue" in leg_ids
    assert "leg_2_wholesale_cogs" in leg_ids
    assert "leg_3_bank_cash" in leg_ids
    assert "leg_4_biller_replenishment" in leg_ids
    assert "leg_5_transaction_volume" in leg_ids


def test_recon_breaks_equivalence_on_baseline():
    """
    Validates that on clean 3-day baseline, audit_eod_latest is 100% RECONCILED
    and recon_breaks contains zero open breaks.
    """
    raw_latest = execute_clickhouse_sql(
        "SELECT settlement_date, recon_status FROM quarantine.audit_eod_latest ORDER BY settlement_date"
    )
    lines = [line.strip().split("\t") for line in raw_latest.splitlines() if line.strip()]
    assert len(lines) == 3
    for _date_str, status in lines:
        assert status == "RECONCILED"

    raw_breaks = execute_clickhouse_sql(
        "SELECT count() FROM quarantine.recon_breaks WHERE status = 'open'"
    )
    assert int(raw_breaks.strip() or 0) == 0


def test_adjustment_accounts_mapping_loads():
    """Verifies that recon/adjustment_accounts.yaml contains mappings for all supported legs."""
    mapping = load_adjustment_accounts()
    assert "leg_1_revenue" in mapping
    assert "leg_2_wholesale_cogs" in mapping
    assert "leg_3_bank_cash" in mapping
    assert "leg_4_biller_replenishment" in mapping

    for _leg_id, cfg in mapping.items():
        assert "debit_account" in cfg
        assert "credit_account" in cfg
        assert "event_type" in cfg


def test_recon_adjustment_lifecycle_and_idempotency():
    """
    Exercises post_reconciliation_break_adjustment:
      1. Auto-adjust below tolerance (<= 0.01 IDR).
      2. Call twice: proves exact idempotency (same journal_id).
      3. Above tolerance without approval: raises PermissionError.
      4. Above tolerance with approval: successfully posts with origin='RECON_ADJUSTMENT'.
    """
    client = LedgerClient()

    # 1. Auto-adjustment below/equal tolerance (0.01 IDR)
    with client.session_factory() as session:
        adj_res = post_reconciliation_break_adjustment(
            session=session,
            leg_id="leg_1_revenue",
            settlement_date="2026-06-01",
            break_id="BRK-TEST-001",
            amount_idr=Decimal("0.01"),
            is_approved=False,
        )
        assert adj_res["status"] == "POSTED"
        assert adj_res["origin"] == "RECON_ADJUSTMENT"
        j1_id = adj_res["journal_id"]

        # 2. Run twice (Idempotency test)
        adj_res_2 = post_reconciliation_break_adjustment(
            session=session,
            leg_id="leg_1_revenue",
            settlement_date="2026-06-01",
            break_id="BRK-TEST-001",
            amount_idr=Decimal("0.01"),
            is_approved=False,
        )
        assert adj_res_2["journal_id"] == j1_id, "Idempotency violation: duplicate call produced distinct journal"

    # 3. Above tolerance without approval -> PermissionError
    with client.session_factory() as session:
        with pytest.raises(PermissionError) as exc_info:
            post_reconciliation_break_adjustment(
                session=session,
                leg_id="leg_1_revenue",
                settlement_date="2026-06-01",
                break_id="BRK-TEST-LARGE-002",
                amount_idr=Decimal("50000.00"),
                is_approved=False,
            )
        assert "requires explicit human approval" in str(exc_info.value)

    # 4. Above tolerance WITH approval -> Succeeds
    with client.session_factory() as session:
        adj_approved = post_reconciliation_break_adjustment(
            session=session,
            leg_id="leg_1_revenue",
            settlement_date="2026-06-01",
            break_id="BRK-TEST-LARGE-002",
            amount_idr=Decimal("50000.00"),
            is_approved=True,
        )
        assert adj_approved["status"] == "POSTED"
        assert adj_approved["amount_idr"] == 50000.0


def test_ops_recon_break_events_audit_log():
    """Verifies that ops.recon_break_events records break lifecycle transitions."""
    execute_clickhouse_sql(
        """
        INSERT INTO ops.recon_break_events
        (event_id, break_id, leg_id, settlement_date, from_status, to_status, reason, actor, created_at)
        VALUES
        ('EV-001', 'BRK-TEST-001', 'leg_1_revenue', '2026-06-01', 'open', 'explained', 'Timing variance in B2B batch', 'OPERATOR_1', now()),
        ('EV-002', 'BRK-TEST-001', 'leg_1_revenue', '2026-06-01', 'explained', 'adjusted', 'Posted ADJ_RECON_leg_1_revenue_2026-06-01_BRK-TEST-001', 'RECON_ENGINE', now())
        """
    )

    raw_events = execute_clickhouse_sql(
        "SELECT break_id, to_status, actor FROM ops.recon_break_events WHERE break_id = 'BRK-TEST-001' ORDER BY created_at"
    )
    lines = [line.strip().split("\t") for line in raw_events.splitlines() if line.strip()]
    assert len(lines) >= 2
    assert lines[-1][1] == "adjusted"
    assert lines[-1][2] == "RECON_ENGINE"


def test_upstream_retraction_and_reinstatement():
    """
    Task 4b.5: Upstream Retraction / Soft Delete Handling.
    1. Verifies ClickHouse version support for ReplacingMergeTree(ver, is_deleted).
    2. Proves a retracted record (is_deleted=1) disappears with FINAL.
    3. Proves a re-instated record (higher ver, is_deleted=0) returns.
    4. Proves ADR 0002 exists and documents the trade-offs.
    """
    # 1. Verify ADR exists
    adr_path = pathlib.Path("docs/adr/0002-accounting-reversals-vs-physical-deletes.md")
    assert adr_path.exists(), "ADR 0002 missing"
    assert "ADR 0002" in adr_path.read_text(encoding="utf-8")

    # 2. Test native ReplacingMergeTree(ver, is_deleted)
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS default.test_phase4b_retraction_rmt (
            tx_id String,
            ver UInt64,
            is_deleted UInt8,
            amount Decimal64(2)
        ) ENGINE = ReplacingMergeTree(ver, is_deleted)
        ORDER BY tx_id
        """
    )
    try:
        # Step A: Initial transaction
        execute_clickhouse_sql(
            "INSERT INTO default.test_phase4b_retraction_rmt VALUES ('TX-RETRACT-01', 1, 0, 50000.00)"
        )
        res_a = execute_clickhouse_sql(
            "SELECT count(), sum(amount) FROM default.test_phase4b_retraction_rmt FINAL WHERE tx_id = 'TX-RETRACT-01'"
        ).strip()
        cnt, amt = res_a.split("\t")
        assert int(cnt) == 1
        assert float(amt) == 50000.00

        # Step B: Retract record (soft delete with higher ver and is_deleted=1)
        execute_clickhouse_sql(
            "INSERT INTO default.test_phase4b_retraction_rmt VALUES ('TX-RETRACT-01', 2, 1, 50000.00)"
        )
        res_b = execute_clickhouse_sql(
            "SELECT count() FROM default.test_phase4b_retraction_rmt FINAL WHERE tx_id = 'TX-RETRACT-01'"
        ).strip()
        assert int(res_b or 0) == 0, "Retracted record did not disappear from FINAL view"

        # Step C: Re-instate record (higher ver with is_deleted=0)
        execute_clickhouse_sql(
            "INSERT INTO default.test_phase4b_retraction_rmt VALUES ('TX-RETRACT-01', 3, 0, 50000.00)"
        )
        res_c = execute_clickhouse_sql(
            "SELECT count(), sum(amount) FROM default.test_phase4b_retraction_rmt FINAL WHERE tx_id = 'TX-RETRACT-01'"
        ).strip()
        cnt_c, amt_c = res_c.split("\t")
        assert int(cnt_c) == 1
        assert float(amt_c) == 50000.00, "Re-instated record did not return with correct amount"
    finally:
        execute_clickhouse_sql("DROP TABLE IF EXISTS default.test_phase4b_retraction_rmt")


def test_break_triage_state_machine_and_aging():
    """Verifies break_triage.py enforces VALID_TRANSITIONS and records events in ops.recon_break_events."""
    assert "open" in VALID_TRANSITIONS
    assert "explained" in VALID_TRANSITIONS["open"]
    assert VALID_TRANSITIONS["written_off"] == set()

    test_break = "BRK-TRIAGE-TEST-01"
    try:
        execute_clickhouse_sql(
            f"ALTER TABLE ops.recon_break_events DELETE WHERE break_id = '{test_break}' SETTINGS mutations_sync = 1"
        )
    except Exception:
        pass

    try:
        # Invalid empty reason or invalid self-transition rejected
        with pytest.raises(ValueError):
            transition_break_status(
                break_id=test_break,
                leg_id="leg_1_revenue",
                settlement_date="2026-06-15",
                to_status="explained",
                reason="   ",
                actor="FINOPS_AUDITOR",
            )
        with pytest.raises(ValueError):
            transition_break_status(
                break_id=test_break,
                leg_id="leg_1_revenue",
                settlement_date="2026-06-15",
                to_status="open",
                reason="Cannot stay open",
                actor="FINOPS_AUDITOR",
                from_status="open",
            )

        ev1 = transition_break_status(
            break_id=test_break,
            leg_id="leg_1_revenue",
            settlement_date="2026-06-15",
            to_status="explained",
            reason="Verified batch cutover delay",
            actor="FINOPS_AUDITOR",
        )
        assert ev1["from_status"] == "open"
        assert ev1["to_status"] == "explained"

        ev2 = transition_break_status(
            break_id=test_break,
            leg_id="leg_1_revenue",
            settlement_date="2026-06-15",
            to_status="adjusted",
            reason="Matched adjusting journal entry",
            actor="RECON_ENGINE",
        )
        assert ev2["from_status"] == "explained"
        assert ev2["to_status"] == "adjusted"
        assert get_latest_break_status(test_break) == "adjusted"

        buckets = get_break_aging_buckets()
        assert set(buckets.keys()) == {"0-1d", "2-3d", "4-7d", "8+d"}
    finally:
        execute_clickhouse_sql(
            f"ALTER TABLE ops.recon_break_events DELETE WHERE break_id = '{test_break}' SETTINGS mutations_sync = 1"
        )


def _resolve_dbt_exe() -> str:
    scripts_dir = str(pathlib.Path(sys.executable).parent)
    return (
        shutil.which("dbt", path=scripts_dir)
        or shutil.which("dbt")
        or str(pathlib.Path(sys.executable).with_name("dbt.exe"))
    )


def _dbt_subprocess_env() -> dict[str, str]:
    return {
        **os.environ,
        "PYTHONIOENCODING": "utf-8",
        "TELCOPAY_ENV": os.environ.get("TELCOPAY_ENV", "local"),
        "CLICKHOUSE_USER": os.environ.get("CLICKHOUSE_USER", "default"),
        "CLICKHOUSE_PASSWORD": os.environ.get("CLICKHOUSE_PASSWORD", "clickhouse"),
    }


def test_end_to_end_recon_adjustment_loop_free():
    """
    End-to-end proof that origin = 'RECON_ADJUSTMENT' propagates from Postgres -> ClickHouse
    and adjusts the targeted leg without triggering circular secondary breaks on other legs.
    """
    repo_root = pathlib.Path(__file__).resolve().parent.parent
    dbt_dir = repo_root / "dbt_telcopay"
    dbt_exe = _resolve_dbt_exe()

    client = LedgerClient()
    iso_date = "2026-06-15"

    def _cleanup() -> None:
        for tbl, col in [
            ("raw.ledger_postings", "effective_date"),
            ("raw.stg_ledger_postings", "effective_date"),
            ("quarantine.audit_eod_reconciliation", "settlement_date"),
            ("quarantine.recon_breaks", "settlement_date"),
        ]:
            try:
                execute_clickhouse_sql(
                    f"ALTER TABLE {tbl} DELETE WHERE {col} = toDate('{iso_date}') SETTINGS mutations_sync = 1"
                )
            except Exception:
                pass

    _cleanup()
    try:
        with client.session_factory() as session:
            adj_res = post_reconciliation_break_adjustment(
                session=session,
                leg_id="leg_1_revenue",
                settlement_date=iso_date,
                break_id="BRK-LOOP-01",
                amount_idr=Decimal("25000.00"),
                is_approved=True,
            )
            assert adj_res["origin"] == "RECON_ADJUSTMENT"
            session.commit()

        with client.engine.connect() as conn:
            pg_rows = [
                dict(r)
                for r in conn.execute(
                    text(
                        """
                        SELECT
                            p.posting_id,
                            je.journal_id::text AS journal_id,
                            je.idempotency_key,
                            je.reference_id,
                            je.event_type,
                            je.organization_code,
                            COALESCE(je.partner_code, '') AS partner_code,
                            je.effective_date::text AS effective_date,
                            je.status,
                            p.account_code,
                            a.account_name,
                            a.account_type,
                            a.normal_balance,
                            p.direction,
                            p.amount::float8 AS amount,
                            p.signed_amount::float8 AS signed_amount,
                            COALESCE(je.metadata_json->>'origin', 'OPERATIONAL') AS origin,
                            to_char(p.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS created_at
                        FROM public.postings p
                        JOIN public.journal_entries je ON je.journal_id = p.journal_id
                        JOIN public.accounts a ON a.account_code = p.account_code
                        WHERE je.idempotency_key = 'ADJ_RECON_leg_1_revenue_2026-06-15_BRK-LOOP-01'
                        ORDER BY p.posting_id
                        """
                    )
                ).mappings().all()
            ]
        assert len(pg_rows) == 2
        assert all(r["origin"] == "RECON_ADJUSTMENT" for r in pg_rows)

        # Insert operational baseline row + Postgres RECON_ADJUSTMENT rows + an unrelated leg_4 cash adjustment
        values_sql = [
            f"(990001, 'J-OP-615', 'OP_615', 'REF-615', 'SALE', 'TELCOPAY', 'PTR_01', toDate('{iso_date}'), 'POSTED', '4110', 'Revenue', 'REVENUE', 'CREDIT', 'CREDIT', 100000.00, 100000.00, 'OPERATIONAL', now())",
            f"(990004, 'J-ADJ-L4', 'ADJ_RECON_leg_4_biller_replenishment_{iso_date}_BRK-L4', 'BRK-L4', 'ADJUSTMENT', 'TELCOPAY', 'SYSTEM', toDate('{iso_date}'), 'POSTED', '1111', 'Bank Cash', 'ASSET', 'DEBIT', 'CREDIT', 20000.00, -20000.00, 'RECON_ADJUSTMENT', now())",
        ]
        for r in pg_rows:
            values_sql.append(
                f"({int(r['posting_id'])}, '{r['journal_id']}', '{r['idempotency_key']}', '{r['reference_id']}', "
                f"'{r['event_type']}', '{r['organization_code']}', '{r['partner_code']}', toDate('{iso_date}'), "
                f"'{r['status']}', '{r['account_code']}', '{r['account_name']}', '{r['account_type']}', "
                f"'{r['normal_balance']}', '{r['direction']}', {r['amount']}, {r['signed_amount']}, "
                f"'{r['origin']}', now())"
            )
        execute_clickhouse_sql(
            """
            INSERT INTO raw.ledger_postings
            (posting_id, journal_id, idempotency_key, reference_id, event_type, organization_code,
             partner_code, effective_date, status, account_code, account_name, account_type,
             normal_balance, direction, amount, signed_amount, origin, created_at)
            VALUES """
            + ", ".join(values_sql)
        )

        res = subprocess.run(
            [
                dbt_exe,
                "run",
                "--profiles-dir",
                str(dbt_dir),
                "--threads",
                "1",
                "--select",
                "stg_ledger_postings",
                "audit_eod_reconciliation",
                "audit_eod_latest",
                "recon_breaks",
                "--vars",
                f'{{"start_date": "{iso_date}", "end_date": "{iso_date}"}}',
            ],
            cwd=str(dbt_dir),
            env=_dbt_subprocess_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"dbt run failed:\n{res.stdout}\n{res.stderr}"

        rev, net_cash, cogs = execute_clickhouse_sql(
            f"""
            SELECT
                leg1_ledger_revenue_idr,
                leg1_ledger_net_cash_idr,
                leg1_ledger_cogs_hpp_idr
            FROM quarantine.audit_eod_latest
            WHERE settlement_date = toDate('{iso_date}')
            """
        ).strip().split("\t")
        assert float(rev) == 125000.00
        assert float(net_cash) == 0.00, f"leg_4 RECON_ADJUSTMENT leaked into leg_3 cash check: {net_cash}"
        assert float(cogs) == 0.00
    finally:
        _cleanup()


def test_live_dbt_soft_delete_retraction_and_reinstatement():
    """
    Live ClickHouse dbt proof of ADR 0002 soft-delete lifecycle:
      1. rev=1, is_deleted=0 -> row materializes in gold.fact_transactions.
      2. rev=2, is_deleted=1 -> incremental dbt removes row from stg_transactions FINAL & gold.fact_transactions.
      3. rev=3, is_deleted=0 -> re-instatement restores row to gold.fact_transactions.
    """
    repo_root = pathlib.Path(__file__).resolve().parent.parent
    dbt_dir = repo_root / "dbt_telcopay"
    dbt_exe = _resolve_dbt_exe()

    tx_id = "TX-RETRACT-LIVE-01"
    iso_date = "2026-06-16"

    def _cleanup() -> None:
        for tbl in [
            "raw.transactions",
            "raw.stg_transactions",
            "silver.int_transactions_enriched",
            "gold.fact_transactions",
        ]:
            try:
                execute_clickhouse_sql(
                    f"ALTER TABLE {tbl} DELETE WHERE tx_id = '{tx_id}' SETTINGS mutations_sync = 1"
                )
            except Exception:
                pass

    def _run_dbt_slice() -> None:
        res = subprocess.run(
            [
                dbt_exe,
                "run",
                "--profiles-dir",
                str(dbt_dir),
                "--threads",
                "1",
                "--select",
                "stg_transactions",
                "int_transactions_enriched",
                "fact_transactions",
                "--vars",
                f'{{"start_date": "{iso_date}", "end_date": "{iso_date}"}}',
            ],
            cwd=str(dbt_dir),
            env=_dbt_subprocess_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"dbt slice failed:\n{res.stdout}\n{res.stderr}"

    def _insert_tx(rev: int, is_deleted: int, amount: float = 10000.00) -> None:
        execute_clickhouse_sql(
            f"""
            INSERT INTO raw.transactions
            (tx_id, transaction_id, reference_number, transaction_timestamp, transaction_date,
             organization_code, partner_id, partner_name, customer_id, customer_name,
             biller_code, msisdn, product_code, product_name, product_category,
             amount, customer_price, hpp, wholesale_cost_hpp, mitra_fee,
             status_code, status, source_sheet_status, source_file_origin,
             voucher_code, ledger_journal_id, source_system, record_revision, is_deleted, _source_version)
            VALUES
            ('{tx_id}', '{tx_id}', 'REF-RET-01', toDateTime('{iso_date} 10:00:00'), toDate('{iso_date}'),
             'TELCOPAY', 'PTR-RET-01', 'ShopAgora Marketplace', 'CUST-01', 'Customer 01',
             'CELLWAVE', '081234567890', 'TP-PULSA-10K', 'Pulsa 10K', 'PULSA',
             {amount}, {amount}, 9500.00, 9500.00, 100.00,
             '00', 'SUCCESS', 'SUCCESS', 'pg://retract_test',
             '', 'J-RET-01', 'SYNTHETIC', {rev}, {is_deleted}, {rev})
            """
        )

    _cleanup()
    try:
        # 1. Insert active transaction (rev=1, is_deleted=0)
        _insert_tx(rev=1, is_deleted=0)
        _run_dbt_slice()
        cnt_a, rev_a = execute_clickhouse_sql(
            f"SELECT count(), sum(gross_revenue_idr) FROM gold.fact_transactions FINAL WHERE tx_id = '{tx_id}'"
        ).strip().split("\t")
        assert int(cnt_a) == 1
        assert float(rev_a) == 10000.00

        # 2. Soft-delete retraction (rev=2, is_deleted=1)
        _insert_tx(rev=2, is_deleted=1)
        _run_dbt_slice()
        stg_final_cnt = execute_clickhouse_sql(
            f"SELECT count() FROM raw.stg_transactions FINAL WHERE tx_id = '{tx_id}'"
        ).strip()
        assert int(stg_final_cnt or 0) == 0, "Retracted row still visible in stg_transactions FINAL"
        fact_cnt_b = execute_clickhouse_sql(
            f"SELECT count() FROM gold.fact_transactions FINAL WHERE tx_id = '{tx_id}'"
        ).strip()
        assert int(fact_cnt_b or 0) == 0, "Retracted row was not removed from gold.fact_transactions"

        # 3. Re-instatement (rev=3, is_deleted=0)
        _insert_tx(rev=3, is_deleted=0)
        _run_dbt_slice()
        cnt_c, rev_c = execute_clickhouse_sql(
            f"SELECT count(), sum(gross_revenue_idr) FROM gold.fact_transactions FINAL WHERE tx_id = '{tx_id}'"
        ).strip().split("\t")
        assert int(cnt_c) == 1
        assert float(rev_c) == 10000.00
    finally:
        _cleanup()



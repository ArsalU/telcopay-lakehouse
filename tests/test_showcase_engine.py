"""
tests/test_showcase_engine.py
=============================
Unit & structural test suite for the multi-day real-clock `Asia/Jakarta` showcase engine,
multi-day Bronze CSV append/NOOP/restatement ingestion, Source 1 partition cutoff fencing,
Dagster showcase schedules/sensors, and auto-shutdown Sentinel TTL logic.
"""

from __future__ import annotations

import datetime
import importlib
import sys
import uuid
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from dagster import DefaultScheduleStatus, DefaultSensorStatus, build_asset_context, build_sensor_context

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


class _FakeMappingsResult:
    def __init__(self, rows: list[dict]):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return self._rows

    def first(self):
        return self._rows[0] if self._rows else None


class _FakeConn:
    def __init__(self, responses=None):
        self.executed: list[tuple[str, object]] = []
        self.responses = list(responses or [])
        self._seq = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.executed.append((sql, params))
        if "nextval('public.showcase_tx_seq')" in sql:
            self._seq += 1
            res = MagicMock()
            res.scalar.return_value = self._seq
            return res
        if "to_regclass" in sql:
            res = MagicMock()
            res.scalar.return_value = True
            return res
        if sql.lstrip().upper().startswith("SELECT") and self.responses:
            nxt = self.responses.pop(0)
            if callable(nxt):
                return nxt(sql, params)
            return nxt
        res = MagicMock()
        res.scalar.return_value = None
        return _FakeMappingsResult([])


class _FakeEngine:
    def __init__(self, conn: _FakeConn):
        self.conn = conn

    def connect(self):
        return self.conn

    def begin(self):
        return self.conn


def test_asia_jakarta_clock_rollover_and_cutover():
    from scripts.showcase_engine import (
        ShowcaseConfig,
        compute_scd2_cutover_utc,
        day_index_for_date,
        is_within_showcase_window,
        now_local,
    )

    # 2026-11-16 16:59:59 UTC == 2026-11-16 23:59:59 WIB
    pre_midnight_utc = datetime.datetime(2026, 11, 16, 16, 59, 59, tzinfo=datetime.UTC)
    assert now_local("Asia/Jakarta", pre_midnight_utc).date() == datetime.date(2026, 11, 16)

    # 2026-11-16 17:00:00 UTC == 2026-11-17 00:00:00 WIB (Midnight rollover!)
    post_midnight_utc = datetime.datetime(2026, 11, 16, 17, 0, 0, tzinfo=datetime.UTC)
    assert now_local("Asia/Jakarta", post_midnight_utc).date() == datetime.date(2026, 11, 17)

    # Day 2 12:00:00 WIB == Day 2 05:00:00 UTC
    cfg3 = ShowcaseConfig(timezone_name="Asia/Jakarta", days=3, scd2_day=2, scd2_hour=12, scd2_minute=0)
    start = datetime.date(2026, 11, 16)
    cutover = compute_scd2_cutover_utc(start, cfg3)
    assert cutover == datetime.datetime(2026, 11, 17, 5, 0, 0, tzinfo=datetime.UTC)

    assert day_index_for_date(start, datetime.date(2026, 11, 16)) == 1
    assert day_index_for_date(start, datetime.date(2026, 11, 18)) == 3
    assert is_within_showcase_window(start, datetime.date(2026, 11, 18), cfg3) is True
    assert is_within_showcase_window(start, datetime.date(2026, 11, 19), cfg3) is False

    # Extending SHOWCASE_DAYS=7 unlocks Days 4..7 from the exact same start_date
    cfg7 = ShowcaseConfig(timezone_name="Asia/Jakarta", days=7)
    assert is_within_showcase_window(start, datetime.date(2026, 11, 22), cfg7) is True
    assert is_within_showcase_window(start, datetime.date(2026, 11, 23), cfg7) is False


def test_scd2_cutover_state_machine_respects_scheduled_hour():
    from scripts.showcase_engine import ShowcaseConfig, apply_scd2_cutover_if_due

    start = datetime.date(2026, 11, 16)
    cutover_utc = datetime.datetime(2026, 11, 17, 5, 0, 0, tzinfo=datetime.UTC)
    cfg = ShowcaseConfig(days=3, scd2_day=2, scd2_hour=12, scd2_minute=0)

    meta_row = {
        "id": 1,
        "start_date": start,
        "showcase_days": 3,
        "timezone_name": "Asia/Jakarta",
        "scd2_cutover_utc": cutover_utc,
        "scd2_cutover_applied": False,
        "ch_master_synced": True,
        "fault_day": 3,
    }

    # Before 12:00 WIB (04:55 UTC): should NOT cut over
    conn_before = _FakeConn(
        responses=[
            _FakeMappingsResult([meta_row]),
            _FakeMappingsResult([meta_row]),
        ]
    )
    fake_client = MagicMock(db_url="postgresql://mock/db", engine=_FakeEngine(conn_before))
    with (
        patch("scripts.showcase_engine.LedgerClient", return_value=fake_client),
        patch("scripts.showcase_engine._sync_master_to_clickhouse") as mock_sync,
    ):
        res = apply_scd2_cutover_if_due(
            config=cfg,
            now_utc=datetime.datetime(2026, 11, 17, 4, 55, 0, tzinfo=datetime.UTC),
            notify=False,
        )
    assert res["transitioned"] is False
    mock_sync.assert_not_called()

    # After 12:00 WIB (05:05 UTC): MUST flip V1->V2 and sync ClickHouse dictionaries once
    conn_after = _FakeConn(
        responses=[
            _FakeMappingsResult([meta_row]),
            _FakeMappingsResult([meta_row]),
        ]
    )
    fake_client_after = MagicMock(db_url="postgresql://mock/db", engine=_FakeEngine(conn_after))
    with (
        patch("scripts.showcase_engine.LedgerClient", return_value=fake_client_after),
        patch("scripts.showcase_engine._sync_master_to_clickhouse", return_value={"catalog_products": 15}) as mock_sync,
        patch("telcopay_orchestration.notifications.discord.send_activity_card") as mock_discord,
    ):
        res_after = apply_scd2_cutover_if_due(
            config=cfg,
            now_utc=datetime.datetime(2026, 11, 17, 5, 5, 0, tzinfo=datetime.UTC),
            notify=True,
        )
    assert res_after["transitioned"] is True
    assert res_after["sync_result"]["catalog_products"] == 15
    mock_sync.assert_called_once()
    mock_discord.assert_called_once()
    executed_sql = "\n".join(s for s, _ in conn_after.executed)
    assert "UPDATE public.master_products" in executed_sql
    assert "UPDATE public.master_partner_contracts" in executed_sql
    assert "scd2_cutover_applied = TRUE" in executed_sql


def test_recover_and_evict_safety_guards():
    from scripts.showcase_engine import (
        ShowcaseConfig,
        evict_settled_ods_partition,
        recover_fault_partition_if_critical,
    )

    cfg = ShowcaseConfig(days=3, fault_day=3)

    # 1. Healthy audit -> recovery is NOOP
    with patch("telcopay_orchestration.assets.monitoring._query_ch_json", return_value=[]):
        res = recover_fault_partition_if_critical(config=cfg, notify=False)
    assert res["status"] == "HEALTHY_NO_ACTION"
    assert res["recovered_dates"] == []

    # 2. Critical variance -> restates Carrier CSV and queues recovery token
    conn = _FakeConn()
    fake_client = MagicMock(db_url="postgresql://mock/db", engine=_FakeEngine(conn))
    with (
        patch(
            "telcopay_orchestration.assets.monitoring._query_ch_json",
            return_value=[{"settlement_date": "2026-11-18", "recon_status": "CRITICAL_VARIANCE"}],
        ),
        patch("scripts.showcase_engine.LedgerClient", return_value=fake_client),
        patch(
            "scripts.showcase_engine.generate_eod_drops_for_date",
            return_value={"biller_csv": str(REPO_ROOT / "README.md")},
        ) as mock_gen,
        patch("dlt_ingest.manifest.compute_file_sha256", return_value="ab" * 32),
        patch("telcopay_orchestration.notifications.discord.send_activity_card") as mock_card,
    ):
        res_rec = recover_fault_partition_if_critical(config=cfg, notify=True)
    assert res_rec["status"] == "RESTATED_AND_QUEUED"
    assert res_rec["recovered_dates"] == ["2026-11-18"]
    mock_gen.assert_called_once_with(
        settlement_date="2026-11-18",
        anomaly_override="NONE",
        restate_biller_only=True,
        config=cfg,
        db_url=None,
    )
    mock_card.assert_called_once()

    # 3. Eviction refuses to delete Hot ODS unless audit status == RECONCILED
    with (
        patch(
            "telcopay_orchestration.assets.monitoring._query_ch_json",
            return_value=[{"recon_status": "CRITICAL_VARIANCE"}],
        ),
        patch("scripts.seed_multi_source.execute_clickhouse_sql") as mock_ch,
    ):
        ev_fail = evict_settled_ods_partition(settlement_date="2026-11-18", config=cfg)
    assert ev_fail["evicted"] is False
    mock_ch.assert_not_called()

    # 4. Eviction proceeds cleanly once RECONCILED
    conn_ev = _FakeConn()
    fake_client_ev = MagicMock(db_url="postgresql://mock/db", engine=_FakeEngine(conn_ev))
    with (
        patch(
            "telcopay_orchestration.assets.monitoring._query_ch_json",
            return_value=[{"recon_status": "RECONCILED"}],
        ),
        patch("scripts.seed_multi_source.execute_clickhouse_sql", side_effect=["42", "", ""]) as mock_ch,
        patch("dlt_ingest.iceberg_catalog.expire_old_iceberg_snapshots"),
        patch("scripts.showcase_engine.LedgerClient", return_value=fake_client_ev),
    ):
        ev_ok = evict_settled_ods_partition(settlement_date="2026-11-18", config=cfg)
    assert ev_ok["evicted"] is True
    assert ev_ok["rows_evicted"] == 42
    assert any("ALTER TABLE ods.live_transactions DELETE" in str(c.args[0]) for c in mock_ch.call_args_list)
    assert any("ALTER TABLE ods.rt_events_hot DELETE" in str(c.args[0]) for c in mock_ch.call_args_list)


def test_ensure_voucherhub_drop_reuses_compact_filename(tmp_path):
    from dlt_ingest.contracts import ParseResult
    from scripts.showcase_engine import _ensure_voucherhub_drop

    s_date = datetime.date(2026, 11, 15)
    compact_csv = tmp_path / "Report_Transaksi_VoucherHub_20261115.csv"
    compact_csv.write_text("dummy\n", encoding="utf-8")
    parsed_rows = [{"tx_id": "VH-20261115-000001", "msisdn": "6281200000001"}]

    with (
        patch(
            "dlt_ingest.contracts.parse_voucherhub_csv_drop",
            return_value=ParseResult(is_valid=True, rejection_reason=None, valid_rows=parsed_rows, quarantined_rows=[]),
        ) as mock_parse,
        patch("generator.simulators.voucherhub_simulator.generate_voucherhub_csv") as mock_gen_vh,
    ):
        resolved_path, resolved_rows = _ensure_voucherhub_drop(
            client=MagicMock(),
            s_date=s_date,
            rows_count=60,
            drop_dir=tmp_path,
        )

    assert resolved_path == compact_csv
    assert resolved_rows == parsed_rows
    mock_parse.assert_called_once_with(compact_csv)
    mock_gen_vh.assert_not_called()


def test_source_1_partition_cutoff_prevents_today_leakage():
    import telcopay_orchestration.assets.ingestion as ing

    # Unpartitioned context -> NO cutoff WHERE clause
    conn_full = _FakeConn()
    client_full = MagicMock(engine=_FakeEngine(conn_full))
    fake_receipt = SimpleNamespace(snapshot_id=10, row_count=0, data_files=[], manifest_list_location="s3://x")
    with (
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(ing, "LedgerClient", return_value=client_full),
        patch.object(ing, "get_postgres_credentials", return_value="postgresql://mock/db"),
        patch.object(ing, "commit_rows_to_iceberg", return_value=fake_receipt),
        patch.object(ing, "sync_iceberg_to_clickhouse_raw"),
        patch.object(ing, "extract_and_commit_gate1_failures", return_value=([], None)),
    ):
        ing.source_1_telcopay_oltp_cdc(build_asset_context())
    sql_unpart = conn_full.executed[0][0]
    assert "cutoff_date" not in sql_unpart

    # Partitioned context -> enforces <= :cutoff_date on BOTH transactions & ledger postings
    conn_part = _FakeConn()
    client_part = MagicMock(engine=_FakeEngine(conn_part))
    ctx_part = build_asset_context(partition_key="2026-11-16")
    with (
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(ing, "execute_clickhouse_sql", return_value="0\t1970-01-01\t0"),
        patch.object(ing, "LedgerClient", return_value=client_part),
        patch.object(ing, "get_postgres_credentials", return_value="postgresql://mock/db"),
        patch.object(ing, "commit_rows_to_iceberg", return_value=fake_receipt),
        patch.object(ing, "sync_iceberg_to_clickhouse_raw"),
        patch.object(ing, "extract_and_commit_gate1_failures", return_value=([], None)),
    ):
        ing.source_1_telcopay_oltp_cdc(ctx_part)
        ing.source_1_ledger_postings_cdc(ctx_part)
    assert "WHERE transaction_date <= :cutoff_date" in conn_part.executed[0][0]
    assert conn_part.executed[0][1] == {"cutoff_date": "2026-11-16"}
    assert "WHERE je.effective_date <= :cutoff_date" in conn_part.executed[1][0]
    assert conn_part.executed[1][1] == {"cutoff_date": "2026-11-16"}

    # Subsequent partition when ClickHouse already holds 2026-11-16 -> incremental append
    conn_day2 = _FakeConn()
    client_day2 = MagicMock(engine=_FakeEngine(conn_day2))
    ctx_day2 = build_asset_context(partition_key="2026-11-17")
    with (
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(ing, "execute_clickhouse_sql", return_value="1000\t2026-11-16\t0"),
        patch.object(ing, "LedgerClient", return_value=client_day2),
        patch.object(ing, "get_postgres_credentials", return_value="postgresql://mock/db"),
        patch.object(ing, "commit_rows_to_iceberg", return_value=fake_receipt) as mock_commit_day2,
        patch.object(ing, "sync_iceberg_to_clickhouse_raw"),
        patch.object(ing, "extract_and_commit_gate1_failures", return_value=([], None)),
    ):
        ing.source_1_telcopay_oltp_cdc(ctx_day2)
        ing.source_1_ledger_postings_cdc(ctx_day2)
    assert "WHERE transaction_date > :after_date AND transaction_date <= :cutoff_date" in conn_day2.executed[0][0]
    assert conn_day2.executed[0][1] == {"after_date": "2026-11-16", "cutoff_date": "2026-11-17"}
    assert "WHERE je.effective_date > :after_date AND je.effective_date <= :cutoff_date" in conn_day2.executed[1][0]
    assert conn_day2.executed[1][1] == {"after_date": "2026-11-16", "cutoff_date": "2026-11-17"}
    assert all(call.kwargs.get("append") is True for call in mock_commit_day2.call_args_list)


def test_source_3_multiday_append_noop_and_restatement(tmp_path: Path):
    import telcopay_orchestration.assets.ingestion as ing
    from dlt_ingest.manifest import ManifestDecision
    from generator.simulators.biller_simulator import generate_biller_settlement_csv

    biller_dir = tmp_path / "data" / "drops" / "biller"
    biller_dir.mkdir(parents=True, exist_ok=True)

    def _sample_tx(tx_id: str, ts: str):
        return [
            {
                "tx_id": tx_id,
                "voucher_code": f"SN-{tx_id}",
                "msisdn": "6281112345678",
                "product_code": "TP-PULSA-10K",
                "wholesale_cost_hpp": Decimal("9700.00"),
                "transaction_timestamp": ts,
                "source_sheet_status": "SUCCESS",
            }
        ]

    generate_biller_settlement_csv(datetime.date(2026, 11, 16), _sample_tx("TP-D1-1", "2026-11-16 10:00:00"), "NONE", biller_dir)
    generate_biller_settlement_csv(datetime.date(2026, 11, 17), _sample_tx("TP-D2-1", "2026-11-17 10:00:00"), "NONE", biller_dir)
    generate_biller_settlement_csv(datetime.date(2026, 11, 18), _sample_tx("TP-D3-1", "2026-11-18 10:00:00"), "NONE", biller_dir)

    receipt = SimpleNamespace(snapshot_id=77, row_count=1, data_files=["f1.parquet"], manifest_list_location="s3://m")

    # 1. Partitioned cutoff 2026-11-17 appends Day 2 when Day 1 is NOOP, and skips Day 3 future file
    def _adm_day2(source, file_name, file_date, **_kw):
        if file_date == "2026-11-16":
            return ManifestDecision(action="NOOP", status="PUBLISHED", reason="dup")
        return ManifestDecision(action="PROCEED", status="VALIDATED", reason="new")

    with (
        patch.object(ing, "REPO_ROOT", tmp_path),
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(ing, "evaluate_manifest_admission", side_effect=_adm_day2),
        patch.object(ing, "record_manifest_entry"),
        patch.object(ing, "commit_rows_to_iceberg", return_value=receipt) as mock_ice,
        patch.object(ing, "sync_iceberg_to_clickhouse_raw") as mock_ch_sync,
    ):
        out = ing.source_3_coretelco_biller_sftp(build_asset_context(partition_key="2026-11-17"))

    assert out.value["files"] == 2
    assert out.value["admitted_files"] == 1
    assert out.value["rows_synced"] == 1
    mock_ice.assert_called_once()
    assert mock_ice.call_args.kwargs["append"] is True
    assert mock_ch_sync.call_args.kwargs["append"] is True

    # 2. Pure NOOP re-run MUST NOT wipe Iceberg / ClickHouse with empty overwrite
    with (
        patch.object(ing, "REPO_ROOT", tmp_path),
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(
            ing,
            "evaluate_manifest_admission",
            return_value=ManifestDecision(action="NOOP", status="PUBLISHED", reason="dup"),
        ),
        patch.object(ing, "_safe_current_snapshot", return_value=(77, 1, "s3://m")),
        patch.object(ing, "commit_rows_to_iceberg") as mock_ice_noop,
        patch.object(ing, "sync_iceberg_to_clickhouse_raw") as mock_ch_noop,
    ):
        out_noop = ing.source_3_coretelco_biller_sftp(build_asset_context(partition_key="2026-11-17"))

    assert out_noop.value["admitted_files"] == 0
    assert out_noop.value["rows_synced"] == 0
    mock_ice_noop.assert_not_called()
    mock_ch_noop.assert_not_called()

    # 3. Day 3 RESTATEMENT rebuilds full valid dataset with append=False (Day 1 + Day 2 + restated Day 3)
    def _adm_restate(source, file_name, file_date, **_kw):
        if file_date in ("2026-11-16", "2026-11-17"):
            return ManifestDecision(action="NOOP", status="PUBLISHED", reason="dup")
        return ManifestDecision(action="RESTATEMENT", status="VALIDATED", reason="restate")

    with (
        patch.object(ing, "REPO_ROOT", tmp_path),
        patch.object(ing, "bootstrap_clickhouse_raw_schema"),
        patch.object(ing, "evaluate_manifest_admission", side_effect=_adm_restate),
        patch.object(ing, "record_manifest_entry"),
        patch.object(ing, "commit_rows_to_iceberg", return_value=receipt) as mock_ice_restate,
        patch.object(ing, "sync_iceberg_to_clickhouse_raw") as mock_ch_restate,
    ):
        out_restate = ing.source_3_coretelco_biller_sftp(build_asset_context(partition_key="2026-11-18"))

    assert out_restate.value["admitted_files"] == 1
    assert out_restate.value["rows_synced"] == 3
    assert mock_ice_restate.call_args.kwargs["append"] is False
    assert mock_ch_restate.call_args.kwargs["append"] is False


def test_dagster_showcase_schedules_and_recovery_sensor(monkeypatch):
    import telcopay_orchestration as tpo
    import telcopay_orchestration.assets.monitoring as mon
    import telcopay_orchestration.sensors as sensors_pkg
    import telcopay_orchestration.sensors.alert_sensors as alerts
    import telcopay_orchestration.showcase_schedules as sched

    # Verify enabled showcase mode flips schedules & sensors to RUNNING
    monkeypatch.setenv("ENABLE_SHOWCASE_SCHEDULES", "true")
    importlib.reload(sched)
    importlib.reload(mon)
    importlib.reload(alerts)
    importlib.reload(sensors_pkg)
    tpo._LAZY_EXPORTS.clear()
    defs = tpo._build_definitions()["defs"]

    sched_names = {s.name: s for s in defs.schedules}
    assert {
        "telcopay_daily_schedule",
        "telcopay_hourly_ods_schedule",
        "showcase_midnight_drop_schedule",
        "showcase_scd2_cutover_schedule",
        "showcase_fault_heal_schedule",
        "showcase_ods_evict_schedule",
    }.issubset(sched_names.keys())
    for s in sched_names.values():
        assert s.default_status == DefaultScheduleStatus.RUNNING
        assert s.execution_timezone == "Asia/Jakarta"

    sensor_names = {s.name: s for s in defs.sensors}
    assert "showcase_recovery_rerun_sensor" in sensor_names
    assert sensor_names["showcase_recovery_rerun_sensor"].default_status == DefaultSensorStatus.RUNNING
    assert sensor_names["reconciliation_circuit_breaker_sensor"].default_status == DefaultSensorStatus.RUNNING
    assert sensor_names["pipeline_failure_alert_sensor"].default_status == DefaultSensorStatus.RUNNING

    # Evaluate recovery sensor RunRequest emission (must be a valid historical partition)
    conn_seq = _FakeConn()
    recovery_partition = (
        datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=7))).date()
        - datetime.timedelta(days=1)
    ).isoformat()
    recovery_token = f"{recovery_partition}:deadbeef12345678"

    def _custom_exec(stmt, params=None):
        res = MagicMock()
        s = str(stmt)
        if "to_regclass" in s:
            res.scalar.return_value = True
        elif "SELECT pending_recovery_partition" in s:
            res.scalar.return_value = recovery_token
        else:
            res.scalar.return_value = None
        return res

    conn_seq.execute = _custom_exec
    fake_client = MagicMock(engine=_FakeEngine(conn_seq))
    sensor_def = sensor_names["showcase_recovery_rerun_sensor"]
    with (
        patch("ledger.client.LedgerClient", return_value=fake_client),
        patch("telcopay_orchestration.assets.ingestion.get_postgres_credentials", return_value="postgresql://mock/db"),
    ):
        sensor_result = sensor_def.evaluate_tick(build_sensor_context(definitions=defs))
    assert len(sensor_result.run_requests) == 1
    assert sensor_result.run_requests[0].partition_key == recovery_partition
    assert sensor_result.cursor == recovery_token

    # Verify unopened (pre-midnight) partition preserves queued recovery token in DB
    conn_future = _FakeConn()
    unopened_partition = (
        datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=7))).date()
        + datetime.timedelta(days=1)
    ).isoformat()
    unopened_token = f"{unopened_partition}:deadbeef99999999"

    def _custom_future_exec(stmt, params=None):
        s = str(stmt)
        conn_future.executed.append((s, params))
        res = MagicMock()
        if "to_regclass" in s:
            res.scalar.return_value = True
        elif "SELECT pending_recovery_partition" in s:
            res.scalar.return_value = unopened_token
        else:
            res.scalar.return_value = None
        return res

    conn_future.execute = _custom_future_exec
    fake_future_client = MagicMock(engine=_FakeEngine(conn_future))
    with (
        patch("ledger.client.LedgerClient", return_value=fake_future_client),
        patch("telcopay_orchestration.assets.ingestion.get_postgres_credentials", return_value="postgresql://mock/db"),
    ):
        sensor_result_skip = sensor_def.evaluate_tick(build_sensor_context(definitions=defs))
    assert not sensor_result_skip.run_requests
    assert sensor_result_skip.skip_message is not None
    assert "not yet open" in sensor_result_skip.skip_message
    assert "UPDATE public.showcase_metadata" not in "\n".join(sql for sql, _ in conn_future.executed)

    # Reset env to default STOPPED state so other tests stay clean
    monkeypatch.delenv("ENABLE_SHOWCASE_SCHEDULES", raising=False)
    importlib.reload(sched)
    importlib.reload(mon)
    importlib.reload(alerts)
    importlib.reload(sensors_pkg)
    tpo._LAZY_EXPORTS.clear()


def test_prod_compose_env_and_sentinel_ttl_hardening():
    compose_prod = (REPO_ROOT / "deploy" / "docker-compose.prod.yml").read_text(encoding="utf-8")
    assert "DBT_TARGET: clickhouse_prod" in compose_prod
    assert "/mnt/data/drops:/opt/dagster/app/data/drops" in compose_prod
    assert "--continuous" in compose_prod
    assert '"--mode", "full"' in compose_prod

    env_example = (REPO_ROOT / "deploy" / ".env.prod.example").read_text(encoding="utf-8")
    for key in (
        "CLICKHOUSE_S3_ACCESS_KEY",
        "CLICKHOUSE_S3_SECRET_KEY",
        "SHOWCASE_MODE",
        "ENABLE_SHOWCASE_SCHEDULES",
        "SHOWCASE_TIMEZONE",
        "SHOWCASE_DAYS",
        "SHOWCASE_TTL_HOURS",
    ):
        assert key in env_example

    sentinel_sh = (REPO_ROOT / "deploy" / "scripts" / "auto_shutdown_sentinel.sh").read_text(encoding="utf-8")
    assert "SHOWCASE_MODE" in sentinel_sh
    assert "SHOWCASE_TTL_HOURS" in sentinel_sh
    assert ".showcase_start_epoch" in sentinel_sh
    assert ".showcase_shutdown_at" in sentinel_sh
    assert "DEADLINE_EPOCH" in sentinel_sh


def test_stream_real_clock_batch_rowmapping_sequence_advances_across_ticks():
    from scripts.showcase_engine import ShowcaseConfig, stream_real_clock_batch

    class _FakeRowMapping(Mapping):
        def __init__(self, data: dict):
            self._data = data

        def __getitem__(self, key):
            return self._data[key]

        def __iter__(self):
            return iter(self._data)

        def __len__(self):
            return len(self._data)

    sample_mapping = _FakeRowMapping({"seq": 1})
    assert not isinstance(sample_mapping, dict)

    seq_cursor = 0
    generate_series_calls = 0
    single_nextval_calls = 0
    inserted_tx_ids: list[str] = []
    ledger_idem_keys: list[str] = []

    def _exec(stmt, params=None):
        nonlocal seq_cursor, generate_series_calls, single_nextval_calls
        sql = str(stmt)
        if "SELECT treasury_posted" in sql:
            res = MagicMock()
            res.scalar.return_value = True
            return res
        if "generate_series" in sql:
            generate_series_calls += 1
            n = int(params["n"])
            batch_rows = [_FakeRowMapping({"seq": seq_cursor + i}) for i in range(1, n + 1)]
            seq_cursor += n
            return _FakeMappingsResult(batch_rows)
        if "nextval('public.showcase_tx_seq')" in sql:
            single_nextval_calls += 1
            seq_cursor += 1
            res = MagicMock()
            res.scalar.return_value = seq_cursor
            return res
        if "INSERT INTO public.transactions" in sql:
            inserted_tx_ids.extend(r["tx_id"] for r in params)
            return MagicMock()
        return MagicMock()

    conn = _FakeConn()
    conn.execute = _exec
    fake_client = MagicMock(engine=_FakeEngine(conn))

    def _fake_ledger_batch(items):
        ledger_idem_keys.extend(it["idempotency_key"] for it in items)
        return [uuid.uuid4() for _ in items]

    fake_client.record_telco_sale_clearing_batch.side_effect = _fake_ledger_batch

    partners = [{"partner_code": "PTR_ECOMM_01", "partner_name": "ShopAgora Marketplace"}]
    skus = [
        {
            "sku_code": "TP-DATA-10GB",
            "denom_idr": 50000,
            "hpp_biller": 48000,
            "harga_jual": 50500,
            "biller_code": "BILLER_CORETELCO",
            "product_name": "CoreTelco Data 10GB",
            "category": "DATA",
        }
    ]
    cfg = ShowcaseConfig(timezone_name="Asia/Jakarta", days=3)

    with (
        patch("scripts.showcase_engine.LedgerClient", return_value=fake_client),
        patch("scripts.showcase_engine.ensure_showcase_baseline", return_value={"start_date": "2026-11-22"}),
        patch("scripts.showcase_engine.apply_scd2_cutover_if_due"),
        patch("scripts.showcase_engine._fetch_active_master_snapshot", return_value=(skus, partners)),
        patch(
            "telcopay_orchestration.ops.ods_promoter.stream_micro_batch_to_ods",
            side_effect=lambda rows, verify_counts=False: {"landed_rows": len(rows)},
        ),
    ):
        r1 = stream_real_clock_batch(
            config=cfg,
            batch_size=174,
            sync_ods=True,
            now_utc=datetime.datetime(2026, 11, 21, 17, 1, 0, tzinfo=datetime.UTC),
        )
        r2 = stream_real_clock_batch(
            config=cfg,
            batch_size=174,
            sync_ods=True,
            now_utc=datetime.datetime(2026, 11, 21, 17, 1, 15, tzinfo=datetime.UTC),
        )

    assert r1["status"] == "OK"
    assert r1["generated_rows"] == 174
    assert r1["first_tx_id"] == "TP-RT-20261122-000001"
    assert r1["last_tx_id"] == "TP-RT-20261122-000174"

    assert r2["status"] == "OK"
    assert r2["generated_rows"] == 174
    assert r2["first_tx_id"] == "TP-RT-20261122-000175"
    assert r2["last_tx_id"] == "TP-RT-20261122-000348"

    assert generate_series_calls == 2
    assert single_nextval_calls == 0
    assert len(ledger_idem_keys) == 348
    assert len(set(ledger_idem_keys)) == 348
    assert len(inserted_tx_ids) == 348
    assert len(set(inserted_tx_ids)) == 348

#!/usr/bin/env python3
"""
scripts/showcase_engine.py
==========================
TelcoPay Lakehouse - Multi-Day Real-Clock Production Showcase Engine

Drives an authentic N-day continuous clearing simulation in real wall-clock time
(`Asia/Jakarta` UTC+7 by default, configurable via `SHOWCASE_DAYS` and `SHOWCASE_TIMEZONE`):

  - Continuous micro-batch streaming (`stream_real_clock_batch`) writing synchronously to:
      1. PostgreSQL OLTP (`public.transactions`) + Double-Entry Ledger (`TELCO_SALE_CLEARING`)
      2. ClickHouse Speed Layer (`ods.rt_events_hot` -> `ods.live_transactions`)
  - Mid-day SCD2 version cutover (`apply_scd2_cutover_if_due`) at Day 2 12:00 WIB:
      Flips `TP-DATA-10GB` and `PTR_ECOMM_01` cleanly from V1 to V2 across PostgreSQL,
      MinIO/GCS Parquet lookups, ClickHouse `raw.master_*`, and ClickHouse dictionaries.
  - Midnight EOD clearing drop (`generate_eod_drops_for_date`) at 00:05 WIB for `D-1`:
      Generates deterministic VoucherHub (`Source 5`), BNV & FCSB Bank (`Source 4`), and
      CoreTelco Carrier SFTP (`Source 3`) CSV drops reconciled against Ledger Book of Record.
      On `SHOWCASE_FAULT_DAY` (default Day 3), injects `PRICE_MISMATCH` + Gate-1 dirty rows
      before `recover_fault_partition_if_critical` restates the Carrier CSV at 00:25 WIB.
  - Post-verification Hot ODS eviction (`evict_settled_ods_partition`) at 00:45 WIB once
      `quarantine.audit_eod_latest` confirms `RECONCILED`.

Enforces Guardrails G-01..G-04 (deterministic keys/timestamps, UTF-8 clean, no plaintext secrets).
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import gc
import logging
import os
import pathlib
import random
import sys
from collections.abc import Mapping
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ledger.client import LedgerClient

logger = logging.getLogger("telcopay.showcase")

DEFAULT_PARTNER_WEIGHTS: dict[str, float] = {
    "PTR_ECOMM_01": 0.26,
    "PTR_WALLET_02": 0.20,
    "PTR_MART_07": 0.15,
    "PTR_REMIT_03": 0.12,
    "PTR_SWITCH_08": 0.10,
    "PTR_OTA_04": 0.08,
    "PTR_COOP_05": 0.05,
    "PTR_BRANCH_06": 0.04,
}

DEFAULT_PARTNER_AFFINITY: dict[str, list[tuple[str, str, float]]] = {
    "PTR_ECOMM_01": [
        ("CUST-PTR_ECOMM_01", "ShopAgora Marketplace", 0.85),
        ("CUST-PTR_ECOMM_01-2", "ShopAgora Digital Checkout 2", 0.10),
        ("CUST-PTR_ECOMM_01-3", "ShopAgora FlashSale 3", 0.05),
    ],
    "PTR_WALLET_02": [
        ("CUST-PTR_WALLET_02", "PocketPay E-Wallet", 0.90),
        ("CUST-PTR_WALLET_02-2", "PocketPay SuperApp BillPay", 0.10),
    ],
    "PTR_REMIT_03": [
        ("CUST-PTR_REMIT_03", "QuickSwitch Remit", 0.85),
        ("CUST-PTR_REMIT_03-2", "QuickSwitch CrossBorder", 0.15),
    ],
}

HERO_SKUS = {"TP-PULSA-25K", "TP-PULSA-50K", "TP-DATA-10GB", "TP-DATA-50GB"}
SECONDARY_SKUS = {"TP-PULSA-100K", "TP-DATA-25GB", "CW-DATA-10GB", "TP-DIGI-STREAM", "TP-DIGI-GAME"}


@dataclasses.dataclass(frozen=True)
class ShowcaseConfig:
    """Runtime parameters governing the multi-day real-clock showcase."""

    timezone_name: str = "Asia/Jakarta"
    days: int = 3
    scd2_day: int = 2
    scd2_hour: int = 12
    scd2_minute: int = 0
    fault_day: int = 3
    fault_mode: str = "PRICE_MISMATCH"
    inject_dirty_rows_on_fault_day: bool = True
    stream_batch_size: int = 5
    voucherhub_daily_rows: int = 60
    start_date_override: str | None = None
    stop_stream_after_window: bool = True


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def load_showcase_config() -> ShowcaseConfig:
    """Load showcase window and fault-injection parameters from environment variables."""
    start_override = (os.environ.get("SHOWCASE_START_DATE") or "").strip() or None
    return ShowcaseConfig(
        timezone_name=os.environ.get("SHOWCASE_TIMEZONE", "Asia/Jakarta").strip() or "Asia/Jakarta",
        days=max(1, int(os.environ.get("SHOWCASE_DAYS", "3"))),
        scd2_day=max(1, int(os.environ.get("SHOWCASE_SCD2_DAY", "2"))),
        scd2_hour=int(os.environ.get("SHOWCASE_SCD2_HOUR", "12")),
        scd2_minute=int(os.environ.get("SHOWCASE_SCD2_MINUTE", "0")),
        fault_day=max(0, int(os.environ.get("SHOWCASE_FAULT_DAY", "3"))),
        fault_mode=(os.environ.get("SHOWCASE_FAULT_MODE", "PRICE_MISMATCH").strip().upper() or "PRICE_MISMATCH"),
        inject_dirty_rows_on_fault_day=_env_bool("SHOWCASE_INJECT_DIRTY_ROWS", True),
        stream_batch_size=max(1, int(os.environ.get("SHOWCASE_STREAM_BATCH_SIZE", "5"))),
        voucherhub_daily_rows=max(10, int(os.environ.get("SHOWCASE_VH_DAILY_ROWS", "60"))),
        start_date_override=start_override,
        stop_stream_after_window=_env_bool("SHOWCASE_STOP_STREAM_AFTER_WINDOW", True),
    )


def _resolve_tz(tz_name: str) -> datetime.tzinfo:
    try:
        return ZoneInfo(tz_name)
    except Exception:
        import pytz

        return pytz.timezone(tz_name)


def now_local(tz_name: str = "Asia/Jakarta", now_utc: datetime.datetime | None = None) -> datetime.datetime:
    """Return timezone-aware current timestamp in `tz_name`."""
    utc_dt = now_utc or datetime.datetime.now(datetime.UTC)
    if utc_dt.tzinfo is None:
        utc_dt = utc_dt.replace(tzinfo=datetime.UTC)
    return utc_dt.astimezone(_resolve_tz(tz_name))


def day_index_for_date(start_date: datetime.date, target_date: datetime.date) -> int:
    """Return 1-based showcase day index relative to `start_date`."""
    return (target_date - start_date).days + 1


def compute_scd2_cutover_utc(start_date: datetime.date, config: ShowcaseConfig) -> datetime.datetime:
    """Calculate the exact UTC timestamp corresponding to Day `scd2_day` at `scd2_hour:scd2_minute` local time."""
    cutover_local_date = start_date + datetime.timedelta(days=max(config.scd2_day - 1, 0))
    tz = _resolve_tz(config.timezone_name)
    local_naive = datetime.datetime(
        cutover_local_date.year,
        cutover_local_date.month,
        cutover_local_date.day,
        config.scd2_hour,
        config.scd2_minute,
        0,
    )
    if hasattr(tz, "localize"):
        cutover_local = tz.localize(local_naive)
    else:
        cutover_local = local_naive.replace(tzinfo=tz)
    return cutover_local.astimezone(datetime.UTC)


def is_within_showcase_window(
    start_date: datetime.date,
    target_date: datetime.date,
    config: ShowcaseConfig,
) -> bool:
    """Return True if `target_date` falls within Day `1..config.days`."""
    idx = day_index_for_date(start_date, target_date)
    return 1 <= idx <= config.days


def build_daily_treasury_spec(
    settlement_date: datetime.date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Build deterministic partner wallet top-up and biller replenishment wire specifications
    so Ledger Book of Record (Leg 1), BNV/FCSB Bank Statements (Leg 4), and Biller Top-Up
    Confirmations (Leg 5) stay 100% conserved per day.
    """
    compact_date = settlement_date.isoformat().replace("-", "")
    partner_topups = [
        {
            "partner_code": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "bank_code": "BNV",
            "organization_code": "TELCOPAY",
            "amount": Decimal("50000000.00"),
            "reference_id": f"TOPUP-BNV-ECOMM-{compact_date}",
        },
        {
            "partner_code": "PTR_WALLET_02",
            "partner_name": "PocketPay E-Wallet",
            "bank_code": "BNV",
            "organization_code": "TELCOPAY",
            "amount": Decimal("35000000.00"),
            "reference_id": f"TOPUP-BNV-WALLET-{compact_date}",
        },
        {
            "partner_code": "PTR_OTA_04",
            "partner_name": "SkyBook Travel OTA",
            "bank_code": "FCSB",
            "organization_code": "TELCOPAY",
            "amount": Decimal("25000000.00"),
            "reference_id": f"TOPUP-FCSB-OTA-{compact_date}",
        },
        {
            "partner_code": "VHR001",
            "partner_name": "VoucherKiosk Pool",
            "bank_code": "FCSB",
            "organization_code": "VOUCHERHUB",
            "amount": Decimal("20000000.00"),
            "reference_id": f"TOPUP-FCSB-VH-{compact_date}",
        },
    ]
    biller_replenishments = [
        {
            "biller_code": "BILLER_CORETELCO",
            "bank_code": "BNV",
            "amount": Decimal("40000000.00"),
            "reference_id": f"REPLENISH-BNV-CTEL-{compact_date}",
        },
        {
            "biller_code": "BILLER_CELLWAVE",
            "bank_code": "FCSB",
            "amount": Decimal("15000000.00"),
            "reference_id": f"REPLENISH-FCSB-CW-{compact_date}",
        },
    ]
    return partner_topups, biller_replenishments


def ensure_daily_treasury_movements(
    client: LedgerClient,
    settlement_date: datetime.date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Idempotently post daily partner top-ups, biller replenishments, and Leg-5 confirmations."""
    partner_topups, biller_replenishments = build_daily_treasury_spec(settlement_date)

    for topup in partner_topups:
        client.record_partner_topup(
            partner_code=topup["partner_code"],
            bank_code=topup["bank_code"],
            amount=topup["amount"],
            idempotency_key=f"IDEM-{topup['reference_id']}",
            effective_date=settlement_date,
            organization_code=topup["organization_code"],
            reference_id=topup["reference_id"],
        )

    for rep in biller_replenishments:
        client.record_biller_topup(
            biller_code=rep["biller_code"],
            bank_code=rep["bank_code"],
            amount=rep["amount"],
            idempotency_key=f"IDEM-{rep['reference_id']}",
            effective_date=settlement_date,
            reference_id=rep["reference_id"],
        )

    with client.engine.begin() as conn:
        for rep in biller_replenishments:
            conn.execute(
                text(
                    """
                    INSERT INTO public.master_biller_topup_confirmations (
                        confirmation_id, settlement_date, biller_code,
                        bank_code, bank_reference, confirmed_topup_idr
                    ) VALUES (
                        :cid, :sdate, :biller, :bank, :ref, :amt
                    )
                    ON CONFLICT (confirmation_id) DO UPDATE SET
                        confirmed_topup_idr = EXCLUDED.confirmed_topup_idr
                    """
                ),
                {
                    "cid": f"CONF-{rep['reference_id']}",
                    "sdate": settlement_date,
                    "biller": rep["biller_code"],
                    "bank": rep["bank_code"],
                    "ref": rep["reference_id"],
                    "amt": rep["amount"],
                },
            )

    return partner_topups, biller_replenishments


def _ensure_showcase_tables(conn: Any) -> None:
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.showcase_metadata (
                id INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
                start_date DATE NOT NULL,
                showcase_days INT NOT NULL,
                timezone_name VARCHAR(64) NOT NULL,
                scd2_cutover_utc TIMESTAMPTZ NOT NULL,
                scd2_cutover_applied BOOLEAN NOT NULL DEFAULT FALSE,
                scd2_applied_at TIMESTAMPTZ NULL,
                ch_master_synced BOOLEAN NOT NULL DEFAULT FALSE,
                fault_day INT NOT NULL DEFAULT 3,
                fault_injected_date DATE NULL,
                fault_recovered_date DATE NULL,
                pending_recovery_partition VARCHAR(32) NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
    )
    conn.execute(
        text(
            "ALTER TABLE public.showcase_metadata "
            "ADD COLUMN IF NOT EXISTS ch_master_synced BOOLEAN NOT NULL DEFAULT FALSE"
        )
    )
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.showcase_daily_state (
                settlement_date DATE PRIMARY KEY,
                treasury_posted BOOLEAN NOT NULL DEFAULT FALSE,
                dirty_rows_injected BOOLEAN NOT NULL DEFAULT FALSE,
                eod_dropped BOOLEAN NOT NULL DEFAULT FALSE,
                eod_anomaly_mode VARCHAR(32) NOT NULL DEFAULT 'NONE',
                eod_recovered BOOLEAN NOT NULL DEFAULT FALSE,
                ods_evicted BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
    )
    conn.execute(text("CREATE SEQUENCE IF NOT EXISTS public.showcase_tx_seq START 1"))


def _set_scd2_phase(conn: Any, cutover_utc: datetime.datetime, v2_active: bool) -> None:
    """
    Set SCD2 temporal validity across `TP-DATA-10GB` and `PTR_ECOMM_01` contract history.

    When `v2_active` is False (Day 1 through Day 2 pre-cutover), V1 has `is_current = TRUE`
    with `valid_to = cutover_utc` and V2 has `valid_from = cutover_utc, is_current = FALSE`.
    At cutover (`now_utc >= cutover_utc`), `v2_active` flips to True atomically.
    """
    conn.execute(
        text(
            """
            UPDATE public.master_products
            SET valid_to = :cutover_utc,
                is_current = :v1_curr
            WHERE sku_code = 'TP-DATA-10GB' AND version_num = 1
            """
        ),
        {"cutover_utc": cutover_utc, "v1_curr": not v2_active},
    )
    conn.execute(
        text(
            """
            UPDATE public.master_products
            SET valid_from = :cutover_utc,
                valid_to = NULL,
                is_current = :v2_curr
            WHERE sku_code = 'TP-DATA-10GB' AND version_num >= 2
            """
        ),
        {"cutover_utc": cutover_utc, "v2_curr": v2_active},
    )
    conn.execute(
        text(
            """
            UPDATE public.master_partner_contracts
            SET valid_to = :cutover_utc,
                is_current = :v1_curr
            WHERE partner_code = 'PTR_ECOMM_01' AND version_num = 1
            """
        ),
        {"cutover_utc": cutover_utc, "v1_curr": not v2_active},
    )
    conn.execute(
        text(
            """
            UPDATE public.master_partner_contracts
            SET valid_from = :cutover_utc,
                valid_to = NULL,
                is_current = :v2_curr
            WHERE partner_code = 'PTR_ECOMM_01' AND version_num >= 2
            """
        ),
        {"cutover_utc": cutover_utc, "v2_curr": v2_active},
    )


def _sync_master_to_clickhouse(db_url: str | None = None) -> dict[str, Any]:
    """
    Refresh MinIO/GCS Parquet lookups and synchronize ClickHouse `raw.master_*`,
    `raw.catalog_products`, `raw.partner_tiers`, and live ODS dictionaries.
    """
    from dlt_ingest.iceberg_catalog import commit_rows_to_iceberg, sync_iceberg_to_clickhouse_raw
    from generator.simulators.master_api_service import (
        export_lookups_to_minio,
        fetch_master_contracts,
        fetch_master_partners,
        fetch_master_products,
    )
    from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
    from scripts.seed_multi_source import bootstrap_clickhouse_raw_schema, execute_clickhouse_sql

    effective_db_url = db_url
    minio_res = export_lookups_to_minio(db_url=effective_db_url)

    bootstrap_clickhouse_raw_schema()
    bootstrap_hot_ods_schema()

    products = fetch_master_products(db_url=effective_db_url, include_history=True)
    for p in products:
        p["is_active"] = 1 if p["is_active"] else 0
        p["is_current"] = 1 if p["is_current"] else 0

    partners = fetch_master_partners(db_url=effective_db_url)
    for pt in partners:
        pt["is_active"] = 1 if pt["is_active"] else 0

    contracts = fetch_master_contracts(db_url=effective_db_url, include_history=True)
    for c in contracts:
        c["is_current"] = 1 if c["is_current"] else 0

    current_products = [p for p in products if p["is_current"] == 1]
    catalog_rows = [
        {
            "product_code": p["sku_code"],
            "product_name": p["product_name"],
            "product_type": p["category"],
            "denom_idr": Decimal(str(p["denom_idr"])).quantize(Decimal("0.01")),
            "hpp_biller": Decimal(str(p["hpp_biller"])).quantize(Decimal("0.01")),
            "harga_jual": Decimal(str(p["harga_jual"])).quantize(Decimal("0.01")),
            "biller_code": p["biller_code"],
            "_dlt_load_id": "showcase_sync",
            "_dlt_id": f"cat-{p['sku_code']}",
        }
        for p in current_products
    ]
    partner_tier_rows = [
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
            "_dlt_load_id": "showcase_sync",
            "_dlt_id": f"ptr-{pt['partner_code']}",
        }
        for pt in partners
    ]

    for ice_tbl, ch_tbl, rows in [
        ("master_products", "raw.master_products", products),
        ("master_partners", "raw.master_partners", partners),
        ("master_partner_contracts", "raw.master_partner_contracts", contracts),
        ("catalog_products", "raw.catalog_products", catalog_rows),
        ("partner_tiers", "raw.partner_tiers", partner_tier_rows),
    ]:
        receipt = commit_rows_to_iceberg("bronze", ice_tbl, rows, append=False)
        sync_iceberg_to_clickhouse_raw("bronze", ice_tbl, ch_tbl, receipt=receipt, append=False)

    execute_clickhouse_sql("SYSTEM RELOAD DICTIONARIES")
    gc.collect()
    return {
        "minio": minio_res.get("status", "unknown"),
        "catalog_products": len(catalog_rows),
        "partner_tiers": len(partner_tier_rows),
        "master_products": len(products),
    }


def ensure_showcase_baseline(
    config: ShowcaseConfig | None = None,
    db_url: str | None = None,
    sync_clickhouse: bool = True,
    now_utc: datetime.datetime | None = None,
) -> dict[str, Any]:
    """
    Initialize or load persistent showcase metadata in PostgreSQL and guarantee ClickHouse
    master dictionaries are populated on first startup.
    """
    cfg = config or load_showcase_config()
    utc_now = now_utc or datetime.datetime.now(datetime.UTC)
    if utc_now.tzinfo is None:
        utc_now = utc_now.replace(tzinfo=datetime.UTC)
    local_dt = now_local(cfg.timezone_name, utc_now)
    client = LedgerClient(db_url=db_url)

    created = False
    ch_synced = False
    with client.engine.begin() as conn:
        _ensure_showcase_tables(conn)
        row = conn.execute(
            text(
                """
                SELECT id, start_date, showcase_days, timezone_name,
                       scd2_cutover_utc, scd2_cutover_applied, ch_master_synced, fault_day
                FROM public.showcase_metadata
                WHERE id = 1
                FOR UPDATE
                """
            )
        ).mappings().first()

        if row is None:
            start_date = (
                datetime.date.fromisoformat(cfg.start_date_override)
                if cfg.start_date_override
                else local_dt.date()
            )
            cutover_utc = compute_scd2_cutover_utc(start_date, cfg)
            v2_active = utc_now >= cutover_utc
            _set_scd2_phase(conn, cutover_utc, v2_active=v2_active)
            conn.execute(
                text(
                    """
                    INSERT INTO public.showcase_metadata (
                        id, start_date, showcase_days, timezone_name,
                        scd2_cutover_utc, scd2_cutover_applied, scd2_applied_at, ch_master_synced, fault_day
                    ) VALUES (
                        1, :start_date, :days, :tz,
                        :cutover_utc, :applied, :applied_at, FALSE, :fault_day
                    )
                    """
                ),
                {
                    "start_date": start_date,
                    "days": cfg.days,
                    "tz": cfg.timezone_name,
                    "cutover_utc": cutover_utc,
                    "applied": v2_active,
                    "applied_at": utc_now if v2_active else None,
                    "fault_day": cfg.fault_day,
                },
            )
            created = True
            applied = v2_active
        else:
            start_date = row["start_date"]
            cutover_utc = row["scd2_cutover_utc"]
            applied = bool(row["scd2_cutover_applied"])
            ch_synced = bool(row.get("ch_master_synced", False))
            if int(row["showcase_days"]) != cfg.days or int(row["fault_day"]) != cfg.fault_day:
                conn.execute(
                    text(
                        """
                        UPDATE public.showcase_metadata
                        SET showcase_days = :days,
                            fault_day = :fault_day,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE id = 1
                        """
                    ),
                    {"days": cfg.days, "fault_day": cfg.fault_day},
                )

    sync_res: dict[str, Any] = {}
    if sync_clickhouse and (created or not ch_synced):
        sync_res = _sync_master_to_clickhouse(db_url=db_url)
        with client.engine.begin() as conn:
            conn.execute(
                text("UPDATE public.showcase_metadata SET ch_master_synced = TRUE WHERE id = 1")
            )

    return {
        "created": created,
        "start_date": start_date.isoformat(),
        "showcase_days": cfg.days,
        "timezone": cfg.timezone_name,
        "local_date": local_dt.date().isoformat(),
        "day_index": day_index_for_date(start_date, local_dt.date()),
        "scd2_cutover_utc": cutover_utc.isoformat(),
        "scd2_cutover_applied": applied,
        "sync_result": sync_res,
    }


def apply_scd2_cutover_if_due(
    config: ShowcaseConfig | None = None,
    db_url: str | None = None,
    sync_clickhouse: bool = True,
    now_utc: datetime.datetime | None = None,
    notify: bool = True,
) -> dict[str, Any]:
    """
    Atomically transition `TP-DATA-10GB` and `PTR_ECOMM_01` from V1 to V2 once wall-clock
    reaches `scd2_cutover_utc`, then propagate lookups to GCS/MinIO and ClickHouse.
    """
    cfg = config or load_showcase_config()
    utc_now = now_utc or datetime.datetime.now(datetime.UTC)
    if utc_now.tzinfo is None:
        utc_now = utc_now.replace(tzinfo=datetime.UTC)

    client = LedgerClient(db_url=db_url)
    ensure_showcase_baseline(cfg, db_url=db_url, sync_clickhouse=sync_clickhouse, now_utc=utc_now)

    transitioned = False
    with client.engine.begin() as conn:
        row = conn.execute(
            text(
                """
                SELECT scd2_cutover_utc, scd2_cutover_applied, start_date
                FROM public.showcase_metadata
                WHERE id = 1
                FOR UPDATE
                """
            )
        ).mappings().first()
        if row is not None and not row["scd2_cutover_applied"] and utc_now >= row["scd2_cutover_utc"]:
            cutover_utc = row["scd2_cutover_utc"]
            _set_scd2_phase(conn, cutover_utc, v2_active=True)
            conn.execute(
                text(
                    """
                    UPDATE public.showcase_metadata
                    SET scd2_cutover_applied = TRUE,
                        scd2_applied_at = :applied_at,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = 1
                    """
                ),
                {"applied_at": utc_now},
            )
            transitioned = True
        else:
            cutover_utc = row["scd2_cutover_utc"] if row else utc_now

    sync_res: dict[str, Any] = {}
    if transitioned and sync_clickhouse:
        sync_res = _sync_master_to_clickhouse(db_url=db_url)
        if notify:
            try:
                from telcopay_orchestration.notifications.discord import send_activity_card

                local_cutover = now_local(cfg.timezone_name, utc_now)
                send_activity_card(
                    title="SCD2 Mid-Day Cutover Executed (V1 -> V2)",
                    description=(
                        f"Promoted `TP-DATA-10GB` and `PTR_ECOMM_01` contract tiers to **V2** "
                        f"at `{local_cutover.strftime('%Y-%m-%d %H:%M:%S %Z')}` across PostgreSQL, "
                        f"object storage Parquet lookups, and ClickHouse dictionaries."
                    ),
                    fields=[
                        {"name": "Cutover UTC", "value": f"`{cutover_utc.isoformat()}`", "inline": True},
                        {"name": "Catalog Rows", "value": f"`{sync_res.get('catalog_products', 0)}`", "inline": True},
                    ],
                    partition_date=local_cutover.date().isoformat(),
                )
            except Exception as exc:
                logger.warning("Failed sending SCD2 cutover Discord notification: %s", exc)

    return {
        "transitioned": transitioned,
        "cutover_utc": cutover_utc.isoformat(),
        "sync_result": sync_res,
    }


def _mark_daily_treasury_state(client: LedgerClient, s_date: datetime.date) -> None:
    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO public.showcase_daily_state (settlement_date, treasury_posted)
                VALUES (:sdate, TRUE)
                ON CONFLICT (settlement_date) DO UPDATE SET
                    treasury_posted = TRUE,
                    updated_at = CURRENT_TIMESTAMP
                """
            ),
            {"sdate": s_date},
        )


def _fetch_active_master_snapshot(db_url: str | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    from generator.simulators.master_api_service import fetch_master_partners, fetch_master_products

    skus = fetch_master_products(db_url=db_url, include_history=False)
    partners = [
        p for p in fetch_master_partners(db_url=db_url) if p.get("organization_code") == "TELCOPAY"
    ]
    return skus, partners


def _pick_partner_and_sku(
    rng: random.Random,
    seq_val: int,
    partners: list[dict[str, Any]],
    skus: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    # Guarantee frequent TP-DATA-10GB + ShopAgora coverage for SCD2 proof pre/post 12:00 WIB
    if seq_val % 10 == 1:
        p = next((pt for pt in partners if pt["partner_code"] == "PTR_ECOMM_01"), partners[0])
        s = next((sk for sk in skus if sk["sku_code"] == "TP-DATA-10GB"), skus[0])
        return p, s

    p_weights = [DEFAULT_PARTNER_WEIGHTS.get(str(p["partner_code"]), 0.05) for p in partners]
    s_weights = [
        0.10 if str(s["sku_code"]) in HERO_SKUS else (0.03 if str(s["sku_code"]) in SECONDARY_SKUS else 0.025)
        for s in skus
    ]
    return rng.choices(partners, weights=p_weights, k=1)[0], rng.choices(skus, weights=s_weights, k=1)[0]


def stream_real_clock_batch(
    config: ShowcaseConfig | None = None,
    batch_size: int | None = None,
    db_url: str | None = None,
    sync_ods: bool = True,
    now_utc: datetime.datetime | None = None,
    *,
    return_ods_rows: bool = False,
    ods_timeout: float | None = None,
) -> dict[str, Any]:
    """
    Generate one live micro-batch anchored to the current `Asia/Jakarta` wall-clock date/time,
    committing synchronously to PostgreSQL OLTP + Double-Entry Ledger and ClickHouse Hot ODS.
    """
    cfg = config or load_showcase_config()
    utc_now = (now_utc or datetime.datetime.now(datetime.UTC)).replace(microsecond=0)
    if utc_now.tzinfo is None:
        utc_now = utc_now.replace(tzinfo=datetime.UTC)

    client = LedgerClient(db_url=db_url)
    baseline = ensure_showcase_baseline(cfg, db_url=db_url, sync_clickhouse=sync_ods, now_utc=utc_now)
    start_date = datetime.date.fromisoformat(baseline["start_date"])
    local_dt = now_local(cfg.timezone_name, utc_now)
    target_date = local_dt.date()
    day_idx = day_index_for_date(start_date, target_date)

    if cfg.stop_stream_after_window and not is_within_showcase_window(start_date, target_date, cfg):
        return {
            "status": "WINDOW_COMPLETED",
            "local_date": target_date.isoformat(),
            "day_index": day_idx,
            "showcase_days": cfg.days,
            "generated_rows": 0,
        }

    # Flip SCD2 V1 -> V2 cleanly before sampling active SKUs if cutover instant has passed
    apply_scd2_cutover_if_due(cfg, db_url=db_url, sync_clickhouse=sync_ods, now_utc=utc_now, notify=True)

    # Post daily partner top-ups & biller replenishments once per WIB day
    with client.engine.connect() as conn:
        t_posted = conn.execute(
            text("SELECT treasury_posted FROM public.showcase_daily_state WHERE settlement_date = :sdate"),
            {"sdate": target_date},
        ).scalar()
    if not t_posted:
        ensure_daily_treasury_movements(client, target_date)
        _mark_daily_treasury_state(client, target_date)

    skus, partners = _fetch_active_master_snapshot(db_url)
    n_rows = batch_size or cfg.stream_batch_size
    compact_date = target_date.isoformat().replace("-", "")
    ts_utc_str = utc_now.strftime("%Y-%m-%d %H:%M:%S")

    with client.engine.connect() as conn:
        if n_rows > 1:
            batch_res = conn.execute(
                text("SELECT nextval('public.showcase_tx_seq') AS seq FROM generate_series(1, :n)"),
                {"n": n_rows},
            )
            rows = batch_res.mappings().all() if hasattr(batch_res, "mappings") else []
            if rows and len(rows) == n_rows and isinstance(rows[0], Mapping) and "seq" in rows[0]:
                seqs = [int(r["seq"]) for r in rows]
            else:
                seqs = [
                    int(conn.execute(text("SELECT nextval('public.showcase_tx_seq')")).scalar())
                    for _ in range(n_rows)
                ]
        else:
            seqs = [int(conn.execute(text("SELECT nextval('public.showcase_tx_seq')")).scalar()) for _ in range(n_rows)]

    rng = random.Random(f"SHOWCASE-RT-{utc_now.isoformat()}-{seqs[0]}")
    oltp_rows: list[dict[str, Any]] = []
    ledger_batch: list[dict[str, Any]] = []
    ods_rows: list[dict[str, Any]] = []

    for seq_val in seqs:
        partner, sku = _pick_partner_and_sku(rng, seq_val, partners, skus)
        p_code = str(partner["partner_code"])
        aff = DEFAULT_PARTNER_AFFINITY.get(p_code, [(f"CUST-{p_code}", str(partner["partner_name"]), 1.0)])
        cust_id, cust_name, _ = rng.choices(aff, weights=[c[2] for c in aff], k=1)[0]

        tx_id = f"TP-RT-{compact_date}-{seq_val:06d}"
        denom = Decimal(str(sku["denom_idr"])).quantize(Decimal("0.01"))
        hpp = Decimal(str(sku["hpp_biller"])).quantize(Decimal("0.01"))
        sell_price = Decimal(str(sku["harga_jual"])).quantize(Decimal("0.01"))
        mitra_fee = ((sell_price - hpp) * Decimal("0.25")).quantize(Decimal("0.01"))
        msisdn = f"62811{rng.randint(10000000, 99999999)}"
        voucher_code = f"TPSN-{compact_date}-{seq_val:06d}"

        ledger_batch.append(
            {
                "tx_id": tx_id,
                "organization_code": "TELCOPAY",
                "gross_sell_amount": sell_price,
                "wholesale_cost_hpp": hpp,
                "idempotency_key": f"IDEM-TP-SALE-{tx_id}",
                "effective_date": target_date,
                "partner_code": p_code,
                "biller_code": str(sku["biller_code"]),
            }
        )
        oltp_rows.append(
            {
                "tx_id": tx_id,
                "transaction_id": tx_id,
                "reference_number": f"REF-{tx_id}",
                "transaction_timestamp": utc_now,
                "transaction_date": target_date,
                "organization_code": "TELCOPAY",
                "partner_id": p_code,
                "partner_name": str(partner["partner_name"]),
                "customer_id": cust_id,
                "customer_name": cust_name,
                "biller_code": str(sku["biller_code"]),
                "msisdn": msisdn,
                "product_code": str(sku["sku_code"]),
                "product_name": str(sku["product_name"]),
                "product_category": str(sku["category"]),
                "amount": sell_price,
                "customer_price": denom,
                "hpp": hpp,
                "wholesale_cost_hpp": hpp,
                "mitra_fee": mitra_fee,
                "status_code": "00",
                "status": "SUCCESS",
                "source_sheet_status": "SUCCESS",
                "source_file_origin": "TELCOPAY_OLTP_CDC",
                "voucher_code": voucher_code,
            }
        )

    journal_ids = client.record_telco_sale_clearing_batch(ledger_batch)
    for row_dict, j_id in zip(oltp_rows, journal_ids):
        row_dict["ledger_journal_id"] = j_id
        ods_rows.append(
            {
                "tx_id": row_dict["tx_id"],
                "transaction_id": row_dict["transaction_id"],
                "reference_number": row_dict["reference_number"],
                "transaction_timestamp": ts_utc_str,
                "transaction_date": target_date.isoformat(),
                "organization_code": "TELCOPAY",
                "partner_id": row_dict["partner_id"],
                "partner_name": row_dict["partner_name"],
                "customer_id": row_dict["customer_id"],
                "customer_name": row_dict["customer_name"],
                "biller_code": row_dict["biller_code"],
                "msisdn": row_dict["msisdn"],
                "product_code": row_dict["product_code"],
                "product_name": row_dict["product_name"],
                "product_category": row_dict["product_category"],
                "amount": row_dict["amount"],
                "customer_price": row_dict["customer_price"],
                "hpp": row_dict["hpp"],
                "wholesale_cost_hpp": row_dict["wholesale_cost_hpp"],
                "mitra_fee": row_dict["mitra_fee"],
                "status_code": "00",
                "status": "SUCCESS",
                "source_sheet_status": "SUCCESS",
                "source_file_origin": "TELCOPAY_OLTP_CDC",
                "source_system": "REALTIME_SIM",
                "voucher_code": row_dict["voucher_code"],
                "ledger_journal_id": str(j_id),
            }
        )

    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO public.transactions (
                    tx_id, transaction_id, reference_number, transaction_timestamp,
                    transaction_date, organization_code, partner_id, partner_name,
                    customer_id, customer_name, biller_code, msisdn,
                    product_code, product_name, product_category,
                    amount, customer_price, hpp, wholesale_cost_hpp, mitra_fee,
                    status_code, status, source_sheet_status, source_file_origin,
                    voucher_code, ledger_journal_id
                ) VALUES (
                    :tx_id, :transaction_id, :reference_number, :transaction_timestamp,
                    :transaction_date, :organization_code, :partner_id, :partner_name,
                    :customer_id, :customer_name, :biller_code, :msisdn,
                    :product_code, :product_name, :product_category,
                    :amount, :customer_price, :hpp, :wholesale_cost_hpp, :mitra_fee,
                    :status_code, :status, :source_sheet_status, :source_file_origin,
                    :voucher_code, :ledger_journal_id
                )
                ON CONFLICT (tx_id) DO NOTHING
                """
            ),
            oltp_rows,
        )

    ods_res: dict[str, Any] = {"landed_rows": 0}
    if sync_ods:
        from telcopay_orchestration.ops.ods_promoter import stream_micro_batch_to_ods

        if ods_timeout is None:
            ods_res = stream_micro_batch_to_ods(ods_rows, verify_counts=False)
        else:
            ods_res = stream_micro_batch_to_ods(ods_rows, verify_counts=False, timeout=ods_timeout)

    result: dict[str, Any] = {
        "status": "OK",
        "local_date": target_date.isoformat(),
        "day_index": day_idx,
        "generated_rows": len(oltp_rows),
        "ods_landed_rows": ods_res.get("landed_rows", 0),
        "first_tx_id": oltp_rows[0]["tx_id"],
        "last_tx_id": oltp_rows[-1]["tx_id"],
    }
    if return_ods_rows:
        result["ods_rows"] = ods_rows
    return result


def _inject_fault_dirty_rows_if_absent(client: LedgerClient, s_date: datetime.date) -> int:
    """Insert 2 Gate-1 validation failure rows into OLTP for DLQ testing (no ledger journal)."""
    date_str = s_date.isoformat()
    compact_date = date_str.replace("-", "")
    dirty_rows = [
        {
            "tx_id": f"TP-FAULT-G1-{compact_date}-01",
            "transaction_id": f"TP-FAULT-G1-{compact_date}-01",
            "reference_number": f"REF-G1-01-{compact_date}",
            "transaction_timestamp": f"{date_str} 03:00:00+00:00",
            "transaction_date": s_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-PTR_ECOMM_01",
            "customer_name": "ShopAgora Marketplace",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110000001",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": Decimal("-15000.00"),
            "customer_price": Decimal("15000.00"),
            "hpp": Decimal("14000.00"),
            "wholesale_cost_hpp": Decimal("14000.00"),
            "mitra_fee": Decimal("0.00"),
            "status_code": "99",
            "status": "FAILED",
            "source_sheet_status": "FAILED_VALIDATION",
            "source_file_origin": "TELCOPAY_OLTP_CDC",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
        {
            "tx_id": f"TP-FAULT-G1-{compact_date}-02",
            "transaction_id": f"TP-FAULT-G1-{compact_date}-02",
            "reference_number": f"REF-G1-02-{compact_date}",
            "transaction_timestamp": f"{date_str} 03:05:00+00:00",
            "transaction_date": s_date,
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_WALLET_02",
            "partner_name": "PocketPay E-Wallet",
            "customer_id": "CUST-PTR_WALLET_02",
            "customer_name": "PocketPay E-Wallet",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110000002",
            "product_code": "",
            "product_name": "",
            "product_category": "UNKNOWN",
            "amount": Decimal("25000.00"),
            "customer_price": Decimal("0.00"),
            "hpp": Decimal("24000.00"),
            "wholesale_cost_hpp": Decimal("24000.00"),
            "mitra_fee": Decimal("0.00"),
            "status_code": "99",
            "status": "FAILED",
            "source_sheet_status": "FAILED_VALIDATION",
            "source_file_origin": "TELCOPAY_OLTP_CDC",
            "voucher_code": "",
            "ledger_journal_id": None,
        },
    ]
    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO public.transactions (
                    tx_id, transaction_id, reference_number, transaction_timestamp,
                    transaction_date, organization_code, partner_id, partner_name,
                    customer_id, customer_name, biller_code, msisdn,
                    product_code, product_name, product_category,
                    amount, customer_price, hpp, wholesale_cost_hpp, mitra_fee,
                    status_code, status, source_sheet_status, source_file_origin,
                    voucher_code, ledger_journal_id
                ) VALUES (
                    :tx_id, :transaction_id, :reference_number, :transaction_timestamp,
                    :transaction_date, :organization_code, :partner_id, :partner_name,
                    :customer_id, :customer_name, :biller_code, :msisdn,
                    :product_code, :product_name, :product_category,
                    :amount, :customer_price, :hpp, :wholesale_cost_hpp, :mitra_fee,
                    :status_code, :status, :source_sheet_status, :source_file_origin,
                    :voucher_code, :ledger_journal_id
                )
                ON CONFLICT (tx_id) DO NOTHING
                """
            ),
            dirty_rows,
        )
    return len(dirty_rows)


def _ensure_voucherhub_drop(
    client: LedgerClient,
    s_date: datetime.date,
    rows_count: int,
    drop_dir: pathlib.Path,
    db_url: str | None = None,
) -> tuple[pathlib.Path, list[dict[str, Any]]]:
    """Generate or reuse VoucherHub CSV for `s_date` without re-posting Ledger rows."""
    from dlt_ingest.contracts import parse_voucherhub_csv_drop
    from generator.simulators.master_api_service import fetch_master_products
    from generator.simulators.voucherhub_simulator import generate_voucherhub_csv

    compact_date = s_date.isoformat().replace("-", "")
    for expected_path in (
        drop_dir / f"Report_Transaksi_VoucherHub_{compact_date}.csv",
        drop_dir / f"Report_Transaksi_VoucherHub_{s_date.isoformat()}.csv",
    ):
        if expected_path.exists():
            parsed = parse_voucherhub_csv_drop(expected_path)
            if parsed.is_valid and parsed.valid_rows:
                return expected_path, parsed.valid_rows

    all_products = fetch_master_products(db_url=db_url, include_history=True)
    active_skus = fetch_master_products(db_url=db_url, include_history=False)
    return generate_voucherhub_csv(
        settlement_date=s_date,
        rows_count=rows_count,
        active_skus=active_skus,
        ledger_client=client,
        output_dir=drop_dir,
        all_products=all_products,
    )


def generate_eod_drops_for_date(
    settlement_date: datetime.date | str | None = None,
    anomaly_override: str | None = None,
    restate_biller_only: bool = False,
    config: ShowcaseConfig | None = None,
    db_url: str | None = None,
    now_utc: datetime.datetime | None = None,
) -> dict[str, Any]:
    """
    Generate EOD CSV drops for `settlement_date` (defaults to `yesterday` in `SHOWCASE_TIMEZONE`).

    Reconciles Source 3 (CoreTelco Biller SFTP), Source 4 (BNV + FCSB Bank Statements), and
    Source 5 (VoucherHub) directly against PostgreSQL OLTP + Double-Entry Ledger transactions.
    """
    from generator.simulators.bank_simulator import generate_bank_mutation_csvs
    from generator.simulators.biller_simulator import generate_biller_settlement_csv

    cfg = config or load_showcase_config()
    utc_now = now_utc or datetime.datetime.now(datetime.UTC)
    local_dt = now_local(cfg.timezone_name, utc_now)
    if settlement_date is None:
        s_date = local_dt.date() - datetime.timedelta(days=1)
    elif isinstance(settlement_date, str):
        s_date = datetime.date.fromisoformat(settlement_date)
    else:
        s_date = settlement_date

    client = LedgerClient(db_url=db_url)
    baseline = ensure_showcase_baseline(cfg, db_url=db_url, sync_clickhouse=False, now_utc=utc_now)
    start_date = datetime.date.fromisoformat(baseline["start_date"])
    day_idx = day_index_for_date(start_date, s_date)

    if not restate_biller_only and not is_within_showcase_window(start_date, s_date, cfg):
        return {
            "status": "OUTSIDE_WINDOW",
            "settlement_date": s_date.isoformat(),
            "day_index": day_idx,
        }

    partner_topups, biller_replenishments = ensure_daily_treasury_movements(client, s_date)

    is_fault_day = cfg.fault_day > 0 and day_idx == cfg.fault_day
    anomaly_mode = (anomaly_override or (cfg.fault_mode if is_fault_day else "NONE")).upper()

    dirty_injected = 0
    if not restate_biller_only and is_fault_day and cfg.inject_dirty_rows_on_fault_day:
        dirty_injected = _inject_fault_dirty_rows_if_absent(client, s_date)

    vh_dir = REPO_ROOT / "data" / "drops" / "voucherhub"
    vh_path, vh_rows = _ensure_voucherhub_drop(client, s_date, cfg.voucherhub_daily_rows, vh_dir, db_url=db_url)

    stats = {"oltp_count": 0, "success_count": 0}

    def _iter_combined_fulfilled():
        with client.engine.connect() as conn:
            stream_conn = (
                conn.execution_options(stream_results=True, max_row_buffer=25_000)
                if hasattr(conn, "execution_options")
                else conn
            )
            res = stream_conn.execute(
                text(
                    """
                    SELECT
                        tx_id,
                        COALESCE(voucher_code, '') AS voucher_code,
                        msisdn,
                        product_code,
                        wholesale_cost_hpp::float8 AS wholesale_cost_hpp,
                        to_char(transaction_timestamp AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS transaction_timestamp,
                        source_sheet_status
                    FROM public.transactions
                    WHERE transaction_date = :sdate
                      AND organization_code = 'TELCOPAY'
                      AND tx_id NOT LIKE 'TP-FAULT-%'
                    ORDER BY tx_id
                    """
                ),
                {"sdate": s_date},
            ).mappings()
            if hasattr(res, "partitions"):
                for chunk in res.partitions(25_000):
                    for r in chunk:
                        row_d = dict(r)
                        stats["oltp_count"] += 1
                        if str(row_d.get("source_sheet_status", "SUCCESS")).upper() == "SUCCESS":
                            stats["success_count"] += 1
                        yield row_d
            else:
                for r in res.all():
                    row_d = dict(r)
                    stats["oltp_count"] += 1
                    if str(row_d.get("source_sheet_status", "SUCCESS")).upper() == "SUCCESS":
                        stats["success_count"] += 1
                    yield row_d

        for r in vh_rows:
            vh_item = {
                "tx_id": r["tx_id"],
                "voucher_code": r.get("voucher_serial") or f"VHSN-{r['tx_id']}",
                "msisdn": r["msisdn"],
                "product_code": r["product_code"],
                "wholesale_cost_hpp": r["wholesale_cost_hpp"],
                "transaction_timestamp": r["transaction_timestamp"],
                "source_sheet_status": r["source_sheet_status"],
            }
            if str(vh_item.get("source_sheet_status", "SUCCESS")).upper() == "SUCCESS":
                stats["success_count"] += 1
            yield vh_item

    biller_dir = REPO_ROOT / "data" / "drops" / "biller"
    biller_path, _ = generate_biller_settlement_csv(
        settlement_date=s_date,
        fulfilled_transactions=_iter_combined_fulfilled(),
        anomaly_mode=anomaly_mode,
        output_dir=biller_dir,
        collect_rows=False,
    )
    if anomaly_mode == "MISSING_IN_BILLER":
        biller_count = max(0, stats["success_count"] - 2)
    elif anomaly_mode == "GHOST_BILLER_CHARGE":
        biller_count = stats["success_count"] + 1
    else:
        biller_count = stats["success_count"]

    bank_res: dict[str, Any] = {}
    if not restate_biller_only:
        compact = s_date.isoformat().replace("-", "")
        bnv_dir = REPO_ROOT / "data" / "drops" / "bank" / "bnv"
        fcsb_dir = REPO_ROOT / "data" / "drops" / "bank" / "fcsb"
        bnv_existing = list(bnv_dir.glob(f"bnv*{compact}*.csv")) if bnv_dir.exists() else []
        fcsb_existing = list(fcsb_dir.glob(f"fcsb*{compact}*.csv")) if fcsb_dir.exists() else []
        if not (bnv_existing and fcsb_existing):
            bank_res = generate_bank_mutation_csvs(
                settlement_date=s_date,
                partner_topups=partner_topups,
                biller_replenishments=biller_replenishments,
                anomaly_mode="NONE",
            )

    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO public.showcase_daily_state (
                    settlement_date, treasury_posted, dirty_rows_injected, eod_dropped, eod_anomaly_mode
                ) VALUES (:sdate, TRUE, :dirty, TRUE, :mode)
                ON CONFLICT (settlement_date) DO UPDATE SET
                    treasury_posted = TRUE,
                    dirty_rows_injected = showcase_daily_state.dirty_rows_injected OR EXCLUDED.dirty_rows_injected,
                    eod_dropped = TRUE,
                    eod_anomaly_mode = EXCLUDED.eod_anomaly_mode,
                    updated_at = CURRENT_TIMESTAMP
                """
            ),
            {"sdate": s_date, "dirty": dirty_injected > 0, "mode": anomaly_mode},
        )
        if is_fault_day and anomaly_mode != "NONE":
            conn.execute(
                text(
                    """
                    UPDATE public.showcase_metadata
                    SET fault_injected_date = :sdate, updated_at = CURRENT_TIMESTAMP
                    WHERE id = 1
                    """
                ),
                {"sdate": s_date},
            )

    return {
        "status": "DROPPED",
        "settlement_date": s_date.isoformat(),
        "day_index": day_idx,
        "anomaly_mode": anomaly_mode,
        "oltp_count": stats["oltp_count"],
        "voucherhub_count": len(vh_rows),
        "biller_count": biller_count,
        "dirty_rows_injected": dirty_injected,
        "biller_csv": str(biller_path),
        "voucherhub_csv": str(vh_path),
        "bank_generated": bool(bank_res),
    }


def recover_fault_partition_if_critical(
    config: ShowcaseConfig | None = None,
    db_url: str | None = None,
    notify: bool = True,
) -> dict[str, Any]:
    """
    Detect any `CRITICAL_VARIANCE` partitions in ClickHouse `quarantine.audit_eod_latest`,
    restate the offending Carrier SFTP CSV (`NONE`), and queue the partition for Dagster replay.
    """
    from dlt_ingest.manifest import compute_file_sha256
    from telcopay_orchestration.assets.monitoring import _query_ch_json

    cfg = config or load_showcase_config()
    try:
        rows = _query_ch_json(
            """
            SELECT
                toString(quarantine.audit_eod_latest.settlement_date) AS settlement_date,
                recon_status,
                variance_gold_vs_biller_hpp_idr
            FROM quarantine.audit_eod_latest
            WHERE recon_status = 'CRITICAL_VARIANCE'
            ORDER BY settlement_date
            """
        )
    except Exception as exc:
        if "UNKNOWN_TABLE" in str(exc) or "Code: 60" in str(exc):
            logger.info("quarantine.audit_eod_latest not initialized yet; skipping fault recovery check.")
            return {"status": "HEALTHY_NO_ACTION", "recovered_dates": [], "reason": "audit_table_not_initialized"}
        raise
    if not rows:
        return {"status": "HEALTHY_NO_ACTION", "recovered_dates": []}

    client = LedgerClient(db_url=db_url)
    recovered_dates: list[str] = []
    recovery_keys: list[str] = []

    for r in rows:
        s_date = str(r["settlement_date"])
        drop_res = generate_eod_drops_for_date(
            settlement_date=s_date,
            anomaly_override="NONE",
            restate_biller_only=True,
            config=cfg,
            db_url=db_url,
        )
        sha = compute_file_sha256(drop_res["biller_csv"])
        recovery_token = f"{s_date}:{sha[:16]}"
        recovered_dates.append(s_date)
        recovery_keys.append(recovery_token)

        with client.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    UPDATE public.showcase_daily_state
                    SET eod_recovered = TRUE,
                        eod_anomaly_mode = 'NONE',
                        updated_at = CURRENT_TIMESTAMP
                    WHERE settlement_date = :sdate
                    """
                ),
                {"sdate": datetime.date.fromisoformat(s_date)},
            )
            conn.execute(
                text(
                    """
                    UPDATE public.showcase_metadata
                    SET fault_recovered_date = :sdate,
                        pending_recovery_partition = :token,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = 1
                    """
                ),
                {"sdate": datetime.date.fromisoformat(s_date), "token": recovery_token},
            )

    if notify:
        try:
            from telcopay_orchestration.notifications.discord import send_activity_card

            send_activity_card(
                title="Carrier Restatement Dropped & Recovery Queued",
                description=(
                    f"Restated clean Source 3 Carrier settlement CSV(s) for `{', '.join(recovered_dates)}` "
                    f"to resolve `CRITICAL_VARIANCE`. Triggering Dagster partition replay."
                ),
                fields=[
                    {"name": "Partitions", "value": f"`{', '.join(recovered_dates)}`", "inline": True},
                    {"name": "Recovery Tokens", "value": f"`{', '.join(recovery_keys)}`", "inline": False},
                ],
                partition_date=recovered_dates[-1],
            )
        except Exception as exc:
            logger.warning("Failed sending fault recovery Discord notification: %s", exc)

    return {
        "status": "RESTATED_AND_QUEUED",
        "recovered_dates": recovered_dates,
        "recovery_tokens": recovery_keys,
    }


def evict_settled_ods_partition(
    settlement_date: datetime.date | str | None = None,
    config: ShowcaseConfig | None = None,
    now_utc: datetime.datetime | None = None,
) -> dict[str, Any]:
    """
    Evict settled Speed Layer rows from `ods.live_transactions` and `ods.rt_events_hot`
    for `settlement_date` strictly after confirming `recon_status == 'RECONCILED'`.
    """
    from scripts.seed_multi_source import execute_clickhouse_sql
    from telcopay_orchestration.assets.monitoring import _query_ch_json

    cfg = config or load_showcase_config()
    local_dt = now_local(cfg.timezone_name, now_utc)
    if settlement_date is None:
        s_date_str = (local_dt.date() - datetime.timedelta(days=1)).isoformat()
    elif isinstance(settlement_date, datetime.date):
        s_date_str = settlement_date.isoformat()
    else:
        s_date_str = str(settlement_date)

    try:
        audit_rows = _query_ch_json(
            f"""
            SELECT recon_status
            FROM quarantine.audit_eod_latest
            WHERE quarantine.audit_eod_latest.settlement_date = toDate('{s_date_str}')
            LIMIT 1
            """
        )
    except Exception as exc:
        if "UNKNOWN_TABLE" in str(exc) or "Code: 60" in str(exc):
            logger.info("quarantine.audit_eod_latest not initialized yet; deferring ODS eviction for %s.", s_date_str)
            return {
                "settlement_date": s_date_str,
                "evicted": False,
                "reason": "audit_status=NOT_INITIALIZED",
            }
        raise
    if not audit_rows or audit_rows[0].get("recon_status") != "RECONCILED":
        status = audit_rows[0].get("recon_status") if audit_rows else "NOT_AUDITED"
        return {
            "settlement_date": s_date_str,
            "evicted": False,
            "reason": f"audit_status={status}",
        }

    remaining = int(
        execute_clickhouse_sql(
            f"SELECT count() FROM ods.live_transactions FINAL WHERE transaction_date = toDate('{s_date_str}')"
        )
        or "0"
    )
    if remaining == 0:
        return {"settlement_date": s_date_str, "evicted": False, "reason": "already_empty"}

    execute_clickhouse_sql(
        f"ALTER TABLE ods.live_transactions DELETE "
        f"WHERE transaction_date = toDate('{s_date_str}') SETTINGS mutations_sync = 1"
    )
    execute_clickhouse_sql(
        f"ALTER TABLE ods.rt_events_hot DELETE "
        f"WHERE transaction_date = toDate('{s_date_str}') SETTINGS mutations_sync = 1"
    )

    try:
        from dlt_ingest.iceberg_catalog import expire_old_iceberg_snapshots

        expire_old_iceberg_snapshots("bronze", "transactions", retention_days=31)
    except Exception as exc:
        logger.warning("Post-eviction Iceberg snapshot maintenance skipped: %s", exc)

    try:
        client = LedgerClient(db_url=None)
        with client.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    UPDATE public.showcase_daily_state
                    SET ods_evicted = TRUE, updated_at = CURRENT_TIMESTAMP
                    WHERE settlement_date = :sdate
                    """
                ),
                {"sdate": datetime.date.fromisoformat(s_date_str)},
            )
    except Exception as exc:
        logger.warning("Could not record ods_evicted state in Postgres: %s", exc)

    return {"settlement_date": s_date_str, "evicted": True, "rows_evicted": remaining}


def get_showcase_status(db_url: str | None = None) -> dict[str, Any]:
    """Return current showcase configuration, window dates, and daily state flags."""
    cfg = load_showcase_config()
    client = LedgerClient(db_url=db_url)
    with client.engine.connect() as conn:
        _ensure_showcase_tables(conn)
        meta = conn.execute(text("SELECT * FROM public.showcase_metadata WHERE id = 1")).mappings().first()
        daily = [
            dict(r)
            for r in conn.execute(
                text("SELECT * FROM public.showcase_daily_state ORDER BY settlement_date")
            ).mappings().all()
        ]
    return {
        "config": dataclasses.asdict(cfg),
        "metadata": dict(meta) if meta else None,
        "daily_state": daily,
    }


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="TelcoPay Real-Clock Multi-Day Showcase CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize showcase baseline & master lookups")
    p_init.add_argument("--no-clickhouse", action="store_true")

    p_tick = sub.add_parser("tick", help="Emit one real-clock micro-batch")
    p_tick.add_argument("--batch-size", type=int, default=None)
    p_tick.add_argument("--no-ods", action="store_true")

    p_cut = sub.add_parser("cutover", help="Apply SCD2 V1->V2 cutover if scheduled time reached")
    p_cut.add_argument("--no-clickhouse", action="store_true")

    p_drop = sub.add_parser("drop-eod", help="Generate EOD CSV drops for a settlement date")
    p_drop.add_argument("--date", default=None, help="YYYY-MM-DD (default: yesterday in showcase TZ)")
    p_drop.add_argument("--anomaly", default=None, help="Override anomaly mode (NONE | PRICE_MISMATCH)")

    sub.add_parser("recover", help="Restate Carrier CSV for any CRITICAL_VARIANCE partitions")

    p_evict = sub.add_parser("evict", help="Evict reconciled Hot ODS partition")
    p_evict.add_argument("--date", default=None, help="YYYY-MM-DD (default: yesterday in showcase TZ)")

    sub.add_parser("status", help="Print showcase metadata & daily status")
    return parser


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    args = _build_arg_parser().parse_args()
    if args.command == "init":
        print(ensure_showcase_baseline(sync_clickhouse=not args.no_clickhouse))
    elif args.command == "tick":
        print(stream_real_clock_batch(batch_size=args.batch_size, sync_ods=not args.no_ods))
    elif args.command == "cutover":
        print(apply_scd2_cutover_if_due(sync_clickhouse=not args.no_clickhouse))
    elif args.command == "drop-eod":
        print(generate_eod_drops_for_date(settlement_date=args.date, anomaly_override=args.anomaly))
    elif args.command == "recover":
        print(recover_fault_partition_if_critical())
    elif args.command == "evict":
        print(evict_settled_ods_partition(settlement_date=args.date))
    elif args.command == "status":
        print(get_showcase_status())


if __name__ == "__main__":
    main()

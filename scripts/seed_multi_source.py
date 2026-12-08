#!/usr/bin/env python3
"""
TelcoPay Lakehouse - Unified 5-Source & Double-Entry Ledger Deterministic Seeder
=====================================================================================
Orchestrates all 5 sources and the Double-Entry Financial Ledger in a single deterministic run:
  1. Applies PostgreSQL migrations `001`-`006` on `telcopay_oltp` (`:5434`).
  2. Seeds historical & current SCD2 master records (`Source 2`) and exports clean Parquet
     lookup tables (`catalog_products`, `partner_tiers`) to MinIO (`telcopay-data-lake-raw`).
  3. Generates `TelcoPay` OLTP transactions (`Source 1`) and `VoucherHub` reseller CSVs (`Source 5`)
     across target settlement dates (default `2026-06-01` .. `2026-06-03`, spanning the `2026-06-02`
     SCD2 cutover on `TP-DATA-10GB` and `ShopAgora Marketplace` `PTR_ECOMM_01`).
  4. Posts balanced Double-Entry Ledger journal entries (`Leg 1`) via `LedgerClient` for every
     partner deposit, biller replenishment, and fulfilled transaction across `TELCOPAY` and `VOUCHERHUB`.
  5. Generates synchronized `CoreTelco` settlement CSVs (`Source 3`) and `BNV` + `FCSB` bank
     statement CSVs (`Source 4`), plus `master_biller_topup_confirmations` (`Leg 5`).
  6. Synchronizes all 5 sources into ClickHouse `raw.*` tables for immediate dbt consumption.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import logging
import os
import random
import sys
import urllib.parse
import urllib.request
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import text

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    drop_iceberg_table,
    extract_and_commit_gate1_failures,
    sync_iceberg_to_clickhouse_raw,
)
from generator.simulators.bank_simulator import generate_bank_mutation_csvs
from generator.simulators.biller_simulator import generate_biller_settlement_csv
from generator.simulators.master_api_service import (
    export_lookups_to_minio,
    fetch_master_contracts,
    fetch_master_partners,
    fetch_master_products,
)
from generator.simulators.voucherhub_simulator import generate_voucherhub_csv
from ledger.client import LedgerClient
from ledger.config import _require_or_local_default
from scripts.migrate_ledger import apply_ledger_migrations

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [MultiSourceSeeder] - %(message)s",
)
logger = logging.getLogger("seed_multi_source")

ANOMALY_MODES = (
    "NONE",
    "MISSING_IN_BILLER",
    "GHOST_BILLER_CHARGE",
    "PRICE_MISMATCH",
    "BANK_DEPOSIT_VARIANCE",
)


def execute_clickhouse_sql(sql: str, database: str = "default", timeout: float = 600.0) -> str:
    """Executes a SQL statement or JSONEachRow insert against ClickHouse over HTTP (:8123)."""
    ch_host = os.getenv("CLICKHOUSE_HOST", "127.0.0.1")
    ch_port = os.getenv("CLICKHOUSE_PORT", "8123")
    ch_user = os.getenv("CLICKHOUSE_USER", "default")
    ch_pass = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")

    params = urllib.parse.urlencode(
        {"database": database, "user": ch_user, "password": ch_pass}
    )
    url = f"http://{ch_host}:{ch_port}/?{params}"
    req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8").strip()
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ClickHouse HTTP {e.code} error: {body}") from e


def insert_clickhouse_json_rows(
    table_full_name: str,
    rows: list[dict[str, Any]],
    async_insert: bool = False,
    timeout: float = 600.0,
) -> None:
    """Bulk-inserts a list of dicts into a ClickHouse table using FORMAT JSONEachRow."""
    if not rows:
        return
    payload_lines = [json.dumps(r, default=str) for r in rows]
    settings_clause = " SETTINGS async_insert=1, wait_for_async_insert=1" if async_insert else ""
    sql = f"INSERT INTO {table_full_name}{settings_clause} FORMAT JSONEachRow\n" + "\n".join(payload_lines) + "\n"
    execute_clickhouse_sql(sql, timeout=timeout)


def bootstrap_clickhouse_raw_schema() -> None:
    """Creates ClickHouse medallion schemas and `raw.*` landing tables for all 5 sources."""
    for db_name in ("raw", "silver", "gold", "quarantine", "dbt_telcopay", "analytics"):
        execute_clickhouse_sql(f"CREATE DATABASE IF NOT EXISTS {db_name}")

    ddl_statements = [
        """
        CREATE TABLE IF NOT EXISTS raw.transactions (
            tx_id String,
            transaction_id String,
            reference_number String,
            transaction_timestamp DateTime,
            transaction_date Date,
            organization_code String,
            partner_id String,
            partner_name String,
            customer_id String,
            customer_name String,
            biller_code String,
            msisdn String,
            product_code String,
            product_name String,
            product_category String,
            amount Decimal(18, 2),
            customer_price Decimal(18, 2),
            hpp Decimal(18, 2),
            wholesale_cost_hpp Decimal(18, 2),
            mitra_fee Decimal(18, 2),
            status_code String,
            status String,
            source_sheet_status String,
            source_file_origin String,
            voucher_code String,
            ledger_journal_id String,
            source_system String DEFAULT 'SYNTHETIC',
            record_revision UInt32 DEFAULT 0,
            is_deleted UInt8 DEFAULT 0,
            _source_file LowCardinality(String) DEFAULT '',
            _source_row UInt32 DEFAULT 0,
            _file_sha256 String DEFAULT '',
            _ingested_at DateTime64(3) DEFAULT now64(3),
            _source_version UInt64 DEFAULT 0,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = ReplacingMergeTree(_source_version, is_deleted)
        PARTITION BY toYYYYMMDD(transaction_date)
        ORDER BY (transaction_date, tx_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.ledger_postings (
            posting_id Int64,
            journal_id String,
            idempotency_key String,
            reference_id String,
            event_type String,
            organization_code String,
            partner_code String,
            effective_date Date,
            status String,
            account_code String,
            account_name String,
            account_type String,
            normal_balance String,
            direction String,
            amount Decimal(18, 2),
            signed_amount Decimal(18, 2),
            origin String DEFAULT 'OPERATIONAL',
            created_at DateTime,
            _source_file LowCardinality(String) DEFAULT '',
            _source_row UInt32 DEFAULT 0,
            _file_sha256 String DEFAULT '',
            _ingested_at DateTime64(3) DEFAULT now64(3),
            _source_version UInt64 DEFAULT 0,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(effective_date)
        ORDER BY (effective_date, journal_id, posting_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.master_products (
            product_record_id Int64,
            sku_code String,
            product_name String,
            category String,
            denom_idr Decimal(18, 2),
            hpp_biller Decimal(18, 2),
            harga_jual Decimal(18, 2),
            biller_code String,
            is_active UInt8,
            valid_from DateTime,
            valid_to Nullable(DateTime),
            is_current UInt8,
            version_num Int32,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (sku_code, version_num)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.master_partners (
            partner_code String,
            legacy_partner_id String,
            partner_name String,
            business_archetype String,
            organization_code String,
            assigned_tier String,
            tier_name String,
            business_line String,
            tax_treatment String,
            rebate_pct Decimal(10, 4),
            discount_idr Decimal(18, 2),
            settlement_bank_code String,
            region String,
            is_active UInt8,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (partner_code)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.master_partner_contracts (
            contract_record_id Int64,
            contract_id String,
            partner_code String,
            partner_name String,
            organization_code String,
            partner_tier String,
            business_line String,
            tax_treatment String,
            custom_rebate_pct Decimal(10, 4),
            valid_from DateTime,
            valid_to Nullable(DateTime),
            is_current UInt8,
            version_num Int32,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (partner_code, version_num)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.master_biller_topup_confirmations (
            confirmation_id String,
            settlement_date Date,
            biller_code String,
            bank_code String,
            bank_reference String,
            confirmed_topup_idr Decimal(18, 2),
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (settlement_date, confirmation_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.biller_settlement (
            settlement_id String,
            settlement_date Date,
            tx_id String,
            biller_serial_number String,
            msisdn String,
            sku_code String,
            biller_status String,
            wholesale_deducted_idr Decimal(18, 2),
            biller_timestamp DateTime,
            _source_file LowCardinality(String) DEFAULT '',
            _source_row UInt32 DEFAULT 0,
            _file_sha256 String DEFAULT '',
            _ingested_at DateTime64(3) DEFAULT now64(3),
            _source_version UInt64 DEFAULT 0,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(settlement_date)
        ORDER BY (settlement_date, settlement_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.bank_mutations (
            mutation_id String,
            settlement_date Date,
            bank_code String,
            account_no String,
            reference_no String,
            description String,
            direction String,
            mutation_category String,
            counterparty_code String,
            raw_amount_str String,
            amount_idr Decimal(18, 2),
            running_balance_idr Decimal(18, 2),
            _source_file LowCardinality(String) DEFAULT '',
            _source_row UInt32 DEFAULT 0,
            _file_sha256 String DEFAULT '',
            _ingested_at DateTime64(3) DEFAULT now64(3),
            _source_version UInt64 DEFAULT 0,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(settlement_date)
        ORDER BY (settlement_date, bank_code, mutation_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.voucherhub_transactions (
            tx_id String,
            transaction_timestamp DateTime,
            settlement_date Date,
            organization_code String,
            reseller_id String,
            reseller_name String,
            msisdn String,
            product_code String,
            product_name String,
            product_category String,
            biller_code String,
            denom_idr Decimal(18, 2),
            wholesale_cost_hpp Decimal(18, 2),
            selling_price_idr Decimal(18, 2),
            reseller_fee_idr Decimal(18, 2),
            status String,
            source_sheet_status String,
            voucher_serial String,
            record_revision UInt32 DEFAULT 0,
            _source_file LowCardinality(String) DEFAULT '',
            _source_row UInt32 DEFAULT 0,
            _file_sha256 String DEFAULT '',
            _ingested_at DateTime64(3) DEFAULT now64(3),
            _source_version UInt64 DEFAULT 0,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMMDD(settlement_date)
        ORDER BY (settlement_date, tx_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.catalog_products (
            product_code String,
            product_name String,
            product_type String,
            denom_idr Decimal(18, 2),
            hpp_biller Decimal(18, 2),
            harga_jual Decimal(18, 2),
            biller_code String,
            _dlt_load_id String,
            _dlt_id String,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (product_code)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.partner_tiers (
            partner_code String,
            legacy_partner_id String,
            partner_name String,
            organization_code String,
            partner_tier String,
            business_line String,
            tax_treatment String,
            rebate_pct Decimal(10, 4),
            discount_idr Decimal(18, 2),
            settlement_bank_code String,
            region String,
            _dlt_load_id String,
            _dlt_id String,
            _loaded_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (partner_code)
        """,
        """
        CREATE TABLE IF NOT EXISTS raw.contract_quarantine_failures (
            tx_id String,
            transaction_id String,
            transaction_timestamp DateTime,
            transaction_date Date,
            organization_code String,
            partner_id String,
            partner_name String,
            customer_name String,
            product_code String,
            product_name String,
            amount Decimal(18, 2),
            customer_price Decimal(18, 2),
            wholesale_cost_hpp Decimal(18, 2),
            source_sheet_status String,
            source_file_origin String,
            failure_reasons Array(String),
            failure_count UInt32,
            quarantined_at DateTime
        ) ENGINE = MergeTree()
        ORDER BY (transaction_date, source_file_origin, tx_id)
        """,
    ]
    for ddl in ddl_statements:
        execute_clickhouse_sql(ddl)

    # Automatic migration for existing event tables to ensure PARTITION BY toYYYYMMDD
    event_tables = [
        ("raw.transactions", "transaction_date", "(transaction_date, tx_id)"),
        ("raw.ledger_postings", "effective_date", "(effective_date, journal_id, posting_id)"),
        ("raw.biller_settlement", "settlement_date", "(settlement_date, settlement_id)"),
        ("raw.bank_mutations", "settlement_date", "(settlement_date, bank_code, mutation_id)"),
        ("raw.voucherhub_transactions", "settlement_date", "(settlement_date, tx_id)"),
    ]
    for full_tbl, date_col, ord_by in event_tables:
        db_part, tbl_part = full_tbl.split(".")
        try:
            part_key = execute_clickhouse_sql(
                f"SELECT partition_key FROM system.tables WHERE database = '{db_part}' AND name = '{tbl_part}'"
            ).strip()
            if not part_key:
                logger.info("Migrating %s to PARTITION BY toYYYYMMDD(%s)...", full_tbl, date_col)
                execute_clickhouse_sql(
                    f"CREATE TABLE IF NOT EXISTS {full_tbl}_part AS {full_tbl} "
                    f"ENGINE = MergeTree() PARTITION BY toYYYYMMDD({date_col}) ORDER BY {ord_by}"
                )
                execute_clickhouse_sql(f"INSERT INTO {full_tbl}_part SELECT * FROM {full_tbl}")
                execute_clickhouse_sql(f"EXCHANGE TABLES {full_tbl} AND {full_tbl}_part")
                execute_clickhouse_sql(f"DROP TABLE {full_tbl}_part")
        except Exception as exc:
            logger.warning("Could not migrate %s partition key: %s", full_tbl, exc)

    # Ensure source_system / is_deleted / origin columns exist
    try:
        execute_clickhouse_sql("ALTER TABLE raw.transactions ADD COLUMN IF NOT EXISTS source_system String DEFAULT 'SYNTHETIC'")
        execute_clickhouse_sql("ALTER TABLE raw.transactions ADD COLUMN IF NOT EXISTS is_deleted UInt8 DEFAULT 0")
        execute_clickhouse_sql("ALTER TABLE raw.ledger_postings ADD COLUMN IF NOT EXISTS origin String DEFAULT 'OPERATIONAL'")
    except Exception:
        pass

    # Ensure ops.ingestion_manifest exists
    try:
        from dlt_ingest.manifest import bootstrap_manifest_schema
        bootstrap_manifest_schema()
    except Exception as exc:
        logger.warning("Could not bootstrap ops.ingestion_manifest: %s", exc)

    # Ensure lineage columns exist on all event tables
    lineage_tables = [
        "raw.transactions",
        "raw.voucherhub_transactions",
        "raw.biller_settlement",
        "raw.bank_mutations",
        "raw.ledger_postings",
    ]
    for tbl in lineage_tables:
        try:
            execute_clickhouse_sql(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS _source_file LowCardinality(String) DEFAULT ''")
            execute_clickhouse_sql(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS _source_row UInt32 DEFAULT 0")
            execute_clickhouse_sql(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS _file_sha256 FixedString(64) DEFAULT '0000000000000000000000000000000000000000000000000000000000000000'")
            execute_clickhouse_sql(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS _ingested_at DateTime64(3, 'UTC') DEFAULT now()")
            execute_clickhouse_sql(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS _source_version UInt64 DEFAULT 0")
        except Exception:
            pass

    # Ensure all atomic __staging and __held tables exist
    all_raw_tables = [
        "raw.transactions",
        "raw.ledger_postings",
        "raw.master_products",
        "raw.master_partners",
        "raw.master_partner_contracts",
        "raw.master_biller_topup_confirmations",
        "raw.biller_settlement",
        "raw.bank_mutations",
        "raw.voucherhub_transactions",
        "raw.catalog_products",
        "raw.partner_tiers",
    ]
    for rt in all_raw_tables:
        execute_clickhouse_sql(f"CREATE TABLE IF NOT EXISTS {rt}__staging AS {rt}")
        execute_clickhouse_sql(f"CREATE TABLE IF NOT EXISTS {rt}__held AS {rt}")

    # Ensure quarantine.dlq_replay_queue exists
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS quarantine.dlq_replay_queue (
            replay_id String,
            tx_id String,
            target_table LowCardinality(String),
            settlement_date Date,
            corrected_payload_json String,
            status LowCardinality(String),
            queued_at DateTime DEFAULT now(),
            replayed_at Nullable(DateTime)
        ) ENGINE = MergeTree()
        ORDER BY (status, settlement_date, tx_id)
        """
    )


def _configure_window_adaptive_scd2(
    client: LedgerClient,
    base_date: datetime.date,
    days: int,
    append_mode: bool = False,
) -> datetime.datetime:
    """Configures the SCD Type 2 cutover timestamp adaptively to the simulation window."""
    if append_mode:
        with client.engine.connect() as conn:
            existing = conn.execute(
                text("SELECT valid_to FROM public.master_products WHERE sku_code = 'TP-DATA-10GB' AND version_num = 1")
            ).scalar()
            if existing is not None:
                logger.info("Preserving existing SCD2 cutover in append mode: %s", existing)
                return existing

    if days == 1:
        # Intra-day cutover at 14:00:00 UTC on the single settlement day
        cutover_dt = datetime.datetime.combine(
            base_date, datetime.time(14, 0, 0), tzinfo=datetime.UTC
        )
    elif days in (2, 3):
        # Day 2 cutover at 00:00:00 UTC (June 2 when starting June 1)
        cutover_dt = datetime.datetime.combine(
            base_date + datetime.timedelta(days=1),
            datetime.time(0, 0, 0),
            tzinfo=datetime.UTC,
        )
    else:
        # Midpoint of the multi-day window
        cutover_dt = datetime.datetime.combine(
            base_date + datetime.timedelta(days=days // 2),
            datetime.time(0, 0, 0),
            tzinfo=datetime.UTC,
        )

    with client.engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE public.master_products
                SET valid_to = :cutover_dt
                WHERE sku_code = 'TP-DATA-10GB' AND version_num = 1;

                UPDATE public.master_products
                SET valid_from = :cutover_dt
                WHERE sku_code = 'TP-DATA-10GB' AND version_num = 2;

                UPDATE public.master_partner_contracts
                SET valid_to = :cutover_dt
                WHERE partner_code = 'PTR_ECOMM_01' AND version_num = 1;

                UPDATE public.master_partner_contracts
                SET valid_from = :cutover_dt
                WHERE partner_code = 'PTR_ECOMM_01' AND version_num = 2;
                """
            ),
            {"cutover_dt": cutover_dt},
        )
    logger.info("Configured window-adaptive SCD2 cutover for %d day(s): %s", days, cutover_dt.isoformat())
    return cutover_dt


def _resolve_sku_for_timestamp(
    all_products: list[dict[str, Any]],
    sku_code: str,
    ts_str: str,
) -> dict[str, Any]:
    """Selects the exact SCD2 product version active at timestamp `ts_str`."""
    for p in all_products:
        if str(p["sku_code"]) == sku_code:
            v_from = str(p["valid_from"])
            v_to = p["valid_to"]
            if v_from <= ts_str and (v_to is None or str(v_to) > ts_str):
                return p
    return next((p for p in all_products if str(p["sku_code"]) == sku_code), all_products[0])


def _resolve_active_skus_for_date(
    all_products: list[dict[str, Any]],
    target_date: datetime.date,
) -> list[dict[str, Any]]:
    """Selects the exact SCD2 product version active on `target_date`."""
    target_dt_str = f"{target_date.isoformat()} 12:00:00"
    active_by_sku: dict[str, dict[str, Any]] = {}
    for p in all_products:
        v_from = str(p["valid_from"])
        v_to = p["valid_to"]
        if v_from <= target_dt_str and (v_to is None or str(v_to) > target_dt_str):
            active_by_sku[p["sku_code"]] = p
    return list(active_by_sku.values())


def sync_all_sources_to_clickhouse_raw(
    db_url: str | None = None,
    biller_rows: list[dict[str, Any]] | None = None,
    bank_mutation_rows: list[dict[str, Any]] | None = None,
    voucherhub_rows: list[dict[str, Any]] | None = None,
    preserve_audit_history: bool = False,
    append_mode: bool = False,
    target_dates: list[str] | None = None,
) -> dict[str, int]:
    """Synchronizes PostgreSQL OLTP/Ledger/Master tables and CSV drop files into ClickHouse `raw.*`."""
    bootstrap_clickhouse_raw_schema()
    client = LedgerClient(db_url=db_url)

    if not preserve_audit_history and not append_mode:
        execute_clickhouse_sql("TRUNCATE TABLE IF EXISTS quarantine.audit_eod_reconciliation")

    if not append_mode:
        for tbl in (
            "raw.transactions",
            "raw.ledger_postings",
            "raw.master_products",
            "raw.master_partners",
            "raw.master_partner_contracts",
            "raw.master_biller_topup_confirmations",
            "raw.biller_settlement",
            "raw.bank_mutations",
            "raw.voucherhub_transactions",
            "raw.catalog_products",
            "raw.partner_tiers",
            "ops.ingestion_manifest",
        ):
            execute_clickhouse_sql(f"TRUNCATE TABLE {tbl}")

        # Drop previous bronze iceberg tables on fresh baseline
        for ice_tbl in (
            "transactions",
            "ledger_postings",
            "master_products",
            "master_partners",
            "master_partner_contracts",
            "master_biller_topup_confirmations",
            "biller_settlement",
            "bank_mutations",
            "voucherhub_transactions",
            "catalog_products",
            "partner_tiers",
        ):
            drop_iceberg_table("bronze", ice_tbl)

        # Drop previous quarantine iceberg tables on fresh baseline
        for q_tbl in ("input_failures", "transformation_failures"):
            drop_iceberg_table("quarantine", q_tbl)

    # Build optional target date filter for append mode
    date_filter_sql = ""
    posting_date_filter_sql = ""
    conf_date_filter_sql = ""
    if append_mode and target_dates:
        quoted = ", ".join(f"'{d}'" for d in target_dates)
        date_filter_sql = f"WHERE transaction_date IN ({quoted})"
        posting_date_filter_sql = f"WHERE je.effective_date IN ({quoted})"
        conf_date_filter_sql = f"WHERE settlement_date IN ({quoted})"

    # 1. Source 1: raw.transactions & raw.ledger_postings from PostgreSQL
    with client.engine.connect() as conn:
        tx_rows = [
            dict(r)
            for r in conn.execute(
                text(
                    f"""
                    SELECT
                        tx_id,
                        transaction_id,
                        reference_number,
                        to_char(transaction_timestamp AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS transaction_timestamp,
                        transaction_date::text AS transaction_date,
                        organization_code,
                        partner_id,
                        partner_name,
                        customer_id,
                        customer_name,
                        biller_code,
                        msisdn,
                        product_code,
                        product_name,
                        product_category,
                        amount::float8 AS amount,
                        customer_price::float8 AS customer_price,
                        hpp::float8 AS hpp,
                        wholesale_cost_hpp::float8 AS wholesale_cost_hpp,
                        mitra_fee::float8 AS mitra_fee,
                        status_code,
                        status,
                        source_sheet_status,
                        source_file_origin,
                        COALESCE(voucher_code, '') AS voucher_code,
                        COALESCE(ledger_journal_id::text, '') AS ledger_journal_id
                    FROM public.transactions
                    {date_filter_sql}
                    ORDER BY transaction_date, tx_id
                    """
                )
            ).mappings().all()
        ]
        now_utc = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        for idx, r in enumerate(tx_rows, start=1):
            r["source_system"] = "SYNTHETIC"
            r["record_revision"] = 0
            r["is_deleted"] = 0
            t_date = str(r.get("transaction_date"))
            src_file = f"pg://telcopay_oltp/public.transactions#{t_date}"
            r["_source_file"] = src_file
            r["_source_row"] = idx
            r["_file_sha256"] = hashlib.sha256(src_file.encode()).hexdigest()
            r["_ingested_at"] = now_utc
            r["_source_version"] = 0

        posting_rows = [
            dict(r)
            for r in conn.execute(
                text(
                    f"""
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
                    {posting_date_filter_sql}
                    ORDER BY je.effective_date, p.posting_id
                    """
                )
            ).mappings().all()
        ]
        for idx, p in enumerate(posting_rows, start=1):
            eff_date = str(p.get("effective_date"))
            src_file = f"pg://telcopay_oltp/public.postings#{eff_date}"
            p["_source_file"] = src_file
            p["_source_row"] = idx
            p["_file_sha256"] = hashlib.sha256(src_file.encode()).hexdigest()
            p["_ingested_at"] = now_utc
            p["_source_version"] = 0

        biller_conf_rows = [
            dict(r)
            for r in conn.execute(
                text(
                    f"""
                    SELECT
                        confirmation_id,
                        settlement_date::text AS settlement_date,
                        biller_code,
                        bank_code,
                        bank_reference,
                        confirmed_topup_idr::float8 AS confirmed_topup_idr
                    FROM public.master_biller_topup_confirmations
                    {conf_date_filter_sql}
                    ORDER BY settlement_date, confirmation_id
                    """
                )
            ).mappings().all()
        ]

    # 2. Source 2: SCD2 Master Tables + Lookup Tables
    products = fetch_master_products(db_url=db_url, include_history=True)
    for p in products:
        p["is_active"] = 1 if p["is_active"] else 0
        p["is_current"] = 1 if p["is_current"] else 0

    partners = fetch_master_partners(db_url=db_url)
    for pt in partners:
        pt["is_active"] = 1 if pt["is_active"] else 0

    contracts = fetch_master_contracts(db_url=db_url, include_history=True)
    for c in contracts:
        c["is_current"] = 1 if c["is_current"] else 0

    current_products = [p for p in products if p["is_current"] == 1]
    catalog_lookup_rows = [
        {
            "product_code": p["sku_code"],
            "product_name": p["product_name"],
            "product_type": p["category"],
            "denom_idr": Decimal(str(p["denom_idr"])).quantize(Decimal("0.01")),
            "hpp_biller": Decimal(str(p["hpp_biller"])).quantize(Decimal("0.01")),
            "harga_jual": Decimal(str(p["harga_jual"])).quantize(Decimal("0.01")),
            "biller_code": p["biller_code"],
            "_dlt_load_id": "seed_multi_source",
            "_dlt_id": f"cat-{p['sku_code']}",
        }
        for p in current_products
    ]

    partner_lookup_rows = [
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
            "_dlt_load_id": "seed_multi_source",
            "_dlt_id": f"ptr-{pt['partner_code']}",
        }
        for pt in partners
    ]

    # 3. Source 3: Biller Settlement CSVs from disk drops via contract & manifest
    from dlt_ingest.contracts import (
        parse_biller_settlement_csv_drop,
        parse_bnv_bank_csv_drop,
        parse_fcsb_bank_csv_drop,
        parse_voucherhub_csv_drop,
        sink_contract_quarantined_rows,
    )
    from dlt_ingest.manifest import (
        evaluate_manifest_admission,
        record_manifest_entry,
    )

    pending_published_manifests: list[dict[str, Any]] = []
    biller_rows = []
    biller_dir = REPO_ROOT / "data" / "drops" / "biller"
    for csv_file in sorted(biller_dir.glob("coretelco_settlement_*.csv")):
        res = parse_biller_settlement_csv_drop(csv_file)
        if not res.is_valid:
            logger.warning("Biller CSV %s rejected: %s", csv_file.name, res.rejection_reason)
            record_manifest_entry(
                source="source_3_biller_coretelco",
                file_name=csv_file.name,
                file_date=res.file_date or "1970-01-01",
                sha256=res.file_sha256,
                row_count=res.row_count,
                trailer_count=res.trailer_count,
                status="REJECTED",
                reason=res.rejection_reason or "contract_violation",
            )
            continue
        adm = evaluate_manifest_admission(
            source="source_3_biller_coretelco",
            file_name=csv_file.name,
            file_date=res.file_date,
            sha256=res.file_sha256,
            row_count=res.row_count,
            trailer_count=res.trailer_count,
            allow_restatement=True,
        )
        if adm.action in ("NOOP", "REJECT"):
            continue
        if res.quarantined_rows:
            sink_contract_quarantined_rows("source_3_biller_coretelco", csv_file.name, res.quarantined_rows)
        biller_rows.extend(res.valid_rows)
        meta = {
            "source": "source_3_biller_coretelco",
            "file_name": csv_file.name,
            "file_date": res.file_date,
            "sha256": res.file_sha256,
            "row_count": len(res.valid_rows),
            "trailer_count": res.trailer_count,
            "reason": res.drift_note or adm.reason or "ingested_successfully",
        }
        record_manifest_entry(status="VALIDATED", **meta)
        pending_published_manifests.append(meta)

    # 4. Source 4: Bank Mutations (BNV + FCSB) from disk drops via contract & manifest
    bank_mutation_rows = []
    bnv_dir = REPO_ROOT / "data" / "drops" / "bank" / "bnv"
    fcsb_dir = REPO_ROOT / "data" / "drops" / "bank" / "fcsb"
    allow_restatement_mode = not append_mode
    for bnv_file in sorted(set(list(bnv_dir.glob("bnv_*.csv")) + list(bnv_dir.glob("bnv_statement_*.csv")))):
        res = parse_bnv_bank_csv_drop(bnv_file)
        if not res.is_valid:
            record_manifest_entry("source_4_bank_bnv", bnv_file.name, res.file_date or "1970-01-01", res.file_sha256, res.row_count, res.trailer_count, "REJECTED", res.rejection_reason or "contract_violation")
            continue
        adm = evaluate_manifest_admission("source_4_bank_bnv", bnv_file.name, res.file_date, res.file_sha256, res.row_count, res.trailer_count, allow_restatement=allow_restatement_mode)
        if adm.action in ("NOOP", "REJECT"):
            continue
        if res.quarantined_rows:
            sink_contract_quarantined_rows("source_4_bank_bnv", bnv_file.name, res.quarantined_rows)
        bank_mutation_rows.extend(res.valid_rows)
        meta = {
            "source": "source_4_bank_bnv",
            "file_name": bnv_file.name,
            "file_date": res.file_date,
            "sha256": res.file_sha256,
            "row_count": len(res.valid_rows),
            "trailer_count": res.trailer_count,
            "reason": res.drift_note or adm.reason or "ingested_successfully",
        }
        record_manifest_entry(status="VALIDATED", **meta)
        pending_published_manifests.append(meta)

    for fcsb_file in sorted(set(list(fcsb_dir.glob("fcsb_*.csv")) + list(fcsb_dir.glob("fcsb_mcm_*.csv")))):
        res = parse_fcsb_bank_csv_drop(fcsb_file)
        if not res.is_valid:
            record_manifest_entry("source_4_bank_fcsb", fcsb_file.name, res.file_date or "1970-01-01", res.file_sha256, res.row_count, res.trailer_count, "REJECTED", res.rejection_reason or "contract_violation")
            continue
        adm = evaluate_manifest_admission("source_4_bank_fcsb", fcsb_file.name, res.file_date, res.file_sha256, res.row_count, res.trailer_count, allow_restatement=allow_restatement_mode)
        if adm.action in ("NOOP", "REJECT"):
            continue
        if res.quarantined_rows:
            sink_contract_quarantined_rows("source_4_bank_fcsb", fcsb_file.name, res.quarantined_rows)
        bank_mutation_rows.extend(res.valid_rows)
        meta = {
            "source": "source_4_bank_fcsb",
            "file_name": fcsb_file.name,
            "file_date": res.file_date,
            "sha256": res.file_sha256,
            "row_count": len(res.valid_rows),
            "trailer_count": res.trailer_count,
            "reason": res.drift_note or adm.reason or "ingested_successfully",
        }
        record_manifest_entry(status="VALIDATED", **meta)
        pending_published_manifests.append(meta)

    # 5. Source 5: VoucherHub Reseller CSVs from disk drops via contract & manifest
    voucherhub_rows = []
    vh_dir = REPO_ROOT / "data" / "drops" / "voucherhub"
    for vh_file in sorted(vh_dir.glob("Report_Transaksi_VoucherHub_*.csv")):
        res = parse_voucherhub_csv_drop(vh_file)
        if not res.is_valid:
            record_manifest_entry("source_5_voucherhub", vh_file.name, res.file_date or "1970-01-01", res.file_sha256, res.row_count, res.trailer_count, "REJECTED", res.rejection_reason or "contract_violation")
            continue
        adm = evaluate_manifest_admission("source_5_voucherhub", vh_file.name, res.file_date, res.file_sha256, res.row_count, res.trailer_count, allow_restatement=True)
        if adm.action in ("NOOP", "REJECT"):
            continue
        if res.quarantined_rows:
            sink_contract_quarantined_rows("source_5_voucherhub", vh_file.name, res.quarantined_rows)
        for r in res.valid_rows:
            r["record_revision"] = 0
        voucherhub_rows.extend(res.valid_rows)
        meta = {
            "source": "source_5_voucherhub",
            "file_name": vh_file.name,
            "file_date": res.file_date,
            "sha256": res.file_sha256,
            "row_count": len(res.valid_rows),
            "trailer_count": res.trailer_count,
            "reason": res.drift_note or adm.reason or "ingested_successfully",
        }
        record_manifest_entry(status="VALIDATED", **meta)
        pending_published_manifests.append(meta)

    # Zone 1: Commit all 5 multi-modal sources to Apache Iceberg (bronze.*)
    iceberg_receipts = {}
    iceberg_receipts["bronze.transactions"] = commit_rows_to_iceberg(
        "bronze", "transactions", tx_rows, append=append_mode
    )
    iceberg_receipts["bronze.ledger_postings"] = commit_rows_to_iceberg(
        "bronze", "ledger_postings", posting_rows, append=append_mode
    )
    iceberg_receipts["bronze.master_biller_topup_confirmations"] = commit_rows_to_iceberg(
        "bronze", "master_biller_topup_confirmations", biller_conf_rows, append=append_mode
    )
    iceberg_receipts["bronze.master_products"] = commit_rows_to_iceberg(
        "bronze", "master_products", products, append=False
    )
    iceberg_receipts["bronze.master_partners"] = commit_rows_to_iceberg(
        "bronze", "master_partners", partners, append=False
    )
    iceberg_receipts["bronze.master_partner_contracts"] = commit_rows_to_iceberg(
        "bronze", "master_partner_contracts", contracts, append=False
    )
    iceberg_receipts["bronze.catalog_products"] = commit_rows_to_iceberg(
        "bronze", "catalog_products", catalog_lookup_rows, append=False
    )
    iceberg_receipts["bronze.partner_tiers"] = commit_rows_to_iceberg(
        "bronze", "partner_tiers", partner_lookup_rows, append=False
    )
    iceberg_receipts["bronze.biller_settlement"] = commit_rows_to_iceberg(
        "bronze", "biller_settlement", biller_rows, append=append_mode
    )
    iceberg_receipts["bronze.bank_mutations"] = commit_rows_to_iceberg(
        "bronze", "bank_mutations", bank_mutation_rows, append=append_mode
    )
    iceberg_receipts["bronze.voucherhub_transactions"] = commit_rows_to_iceberg(
        "bronze", "voucherhub_transactions", voucherhub_rows, append=append_mode
    )

    # Zone 4: In-flight Gate 1 Vectorized Quarantine commit to Apache Iceberg
    _, g1_receipt = extract_and_commit_gate1_failures(tx_rows, append=append_mode)
    if g1_receipt:
        iceberg_receipts["quarantine.input_failures"] = g1_receipt

    # Zone 1 -> Zone 2 Ingestion: Populate ClickHouse `raw.*` directly from
    # the committed Apache Iceberg Parquet snapshots on S3/MinIO via `icebergS3` / `s3`
    sync_iceberg_to_clickhouse_raw(
        "bronze", "transactions", "raw.transactions",
        receipt=iceberg_receipts["bronze.transactions"], append=append_mode,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "ledger_postings", "raw.ledger_postings",
        receipt=iceberg_receipts["bronze.ledger_postings"], append=append_mode,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "master_biller_topup_confirmations", "raw.master_biller_topup_confirmations",
        receipt=iceberg_receipts["bronze.master_biller_topup_confirmations"], append=append_mode,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "master_products", "raw.master_products",
        receipt=iceberg_receipts["bronze.master_products"], append=False,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "master_partners", "raw.master_partners",
        receipt=iceberg_receipts["bronze.master_partners"], append=False,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "master_partner_contracts", "raw.master_partner_contracts",
        receipt=iceberg_receipts["bronze.master_partner_contracts"], append=False,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "catalog_products", "raw.catalog_products",
        receipt=iceberg_receipts["bronze.catalog_products"], append=False,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "partner_tiers", "raw.partner_tiers",
        receipt=iceberg_receipts["bronze.partner_tiers"], append=False,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "biller_settlement", "raw.biller_settlement",
        receipt=iceberg_receipts["bronze.biller_settlement"], append=append_mode,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "bank_mutations", "raw.bank_mutations",
        receipt=iceberg_receipts["bronze.bank_mutations"], append=append_mode,
    )
    sync_iceberg_to_clickhouse_raw(
        "bronze", "voucherhub_transactions", "raw.voucherhub_transactions",
        receipt=iceberg_receipts["bronze.voucherhub_transactions"], append=append_mode,
    )

    for meta in pending_published_manifests:
        record_manifest_entry(status="PUBLISHED", **meta)

    return {
        "raw.transactions": len(tx_rows),
        "raw.ledger_postings": len(posting_rows),
        "raw.master_products": len(products),
        "raw.master_partners": len(partners),
        "raw.master_partner_contracts": len(contracts),
        "raw.master_biller_topup_confirmations": len(biller_conf_rows),
        "raw.biller_settlement": len(biller_rows),
        "raw.bank_mutations": len(bank_mutation_rows),
        "raw.voucherhub_transactions": len(voucherhub_rows),
        "raw.catalog_products": len(catalog_lookup_rows),
        "raw.partner_tiers": len(partner_lookup_rows),
        "iceberg_snapshots": {k: v.snapshot_id for k, v in iceberg_receipts.items()},
    }


def run_full_multi_source_seed(
    days: int = 3,
    rows_per_day: int = 500,
    anomaly_mode: str = "NONE",
    start_date: str = "2026-06-01",
    db_url: str | None = None,
    sync_clickhouse: bool = True,
    inject_dirty_rows: bool = False,
    preserve_audit_history: bool = False,
    append_mode: bool = False,
    imperfection_rate: float = 0.0,
) -> dict[str, Any]:
    """
    Executes the deterministic 5-Source + Double-Entry Ledger seeding pipeline.
    Enforces `TELCOPAY_SIGNER_ROLE=generator` when unset so synthetic seeded entries
    use the dedicated `ED25519_PRIVATE_KEY_HEX_GENERATOR` signing identity.
    """
    prev_signer_role = os.environ.get("TELCOPAY_SIGNER_ROLE")
    if prev_signer_role is None:
        os.environ["TELCOPAY_SIGNER_ROLE"] = "generator"
    try:
        return _run_full_multi_source_seed_impl(
            days=days,
            rows_per_day=rows_per_day,
            anomaly_mode=anomaly_mode,
            start_date=start_date,
            db_url=db_url,
            sync_clickhouse=sync_clickhouse,
            inject_dirty_rows=inject_dirty_rows,
            preserve_audit_history=preserve_audit_history,
            append_mode=append_mode,
            imperfection_rate=imperfection_rate,
        )
    finally:
        if prev_signer_role is None:
            os.environ.pop("TELCOPAY_SIGNER_ROLE", None)
        else:
            os.environ["TELCOPAY_SIGNER_ROLE"] = prev_signer_role


def _run_full_multi_source_seed_impl(
    days: int = 3,
    rows_per_day: int = 500,
    anomaly_mode: str = "NONE",
    start_date: str = "2026-06-01",
    db_url: str | None = None,
    sync_clickhouse: bool = True,
    inject_dirty_rows: bool = False,
    preserve_audit_history: bool = False,
    append_mode: bool = False,
    imperfection_rate: float = 0.0,
) -> dict[str, Any]:
    """Internal implementation of deterministic 5-source & ledger seeding."""
    mode = anomaly_mode.strip().upper()
    if mode not in ANOMALY_MODES:
        raise ValueError(f"Unsupported anomaly_mode {anomaly_mode!r}; expected one of {ANOMALY_MODES}")

    client = LedgerClient(db_url=db_url)
    base_date = datetime.date.fromisoformat(start_date)

    if not append_mode:
        logger.info("Step 1/6: Applying PostgreSQL Ledger & SCD2 migrations 001-006 (Fresh Baseline)...")
        with client.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    DROP TABLE IF EXISTS public.master_biller_topup_confirmations CASCADE;
                    DROP TABLE IF EXISTS public.master_partner_contracts CASCADE;
                    DROP TABLE IF EXISTS public.master_partners CASCADE;
                    DROP TABLE IF EXISTS public.master_products CASCADE;
                    DROP TABLE IF EXISTS public.master_pricing_tiers CASCADE;
                    DROP TABLE IF EXISTS public.transactions CASCADE;
                    DROP TABLE IF EXISTS public.security_audit_events CASCADE;
                    DROP TABLE IF EXISTS public.postings CASCADE;
                    DROP TABLE IF EXISTS public.journal_entries CASCADE;
                    DROP TABLE IF EXISTS public.account_balances CASCADE;
                    DROP TABLE IF EXISTS public.accounts CASCADE;
                    DROP TABLE IF EXISTS public.schema_migrations CASCADE;
                    """
                )
            )
        applied_migrations = apply_ledger_migrations(db_url=db_url, max_migration_num=7)
        logger.info("Applied migrations: %s", ", ".join(applied_migrations))
        _configure_window_adaptive_scd2(client, base_date, days, append_mode=False)

        # Clean old CSV drops so file globs only reflect current run
        for sub in ("biller", "bank/bnv", "bank/fcsb", "voucherhub"):
            drop_dir = REPO_ROOT / "data" / "drops" / sub
            drop_dir.mkdir(parents=True, exist_ok=True)
            for old_csv in drop_dir.glob("*.csv"):
                old_csv.unlink()
    else:
        logger.info("Step 1/6: Append mode active - preserving existing PostgreSQL Ledger tables, accounts, and drops...")
        with client.engine.connect() as conn:
            table_exists = conn.execute(
                text("SELECT to_regclass('public.transactions') IS NOT NULL")
            ).scalar()
        if not table_exists:
            applied_migrations = client.apply_migrations(max_migration_num=7)
            logger.info("Applied migrations: %s", ", ".join(applied_migrations))
        _configure_window_adaptive_scd2(client, base_date, days, append_mode=True)

    logger.info("Step 2/6: Exporting Source 2 SCD2 Master Lookups to MinIO Parquet...")
    lookup_export_res = export_lookups_to_minio(db_url=db_url)

    all_products = fetch_master_products(db_url=db_url, include_history=True)
    all_partners = fetch_master_partners(db_url=db_url)
    telcopay_partners = [p for p in all_partners if p["organization_code"] == "TELCOPAY"]

    base_date = datetime.date.fromisoformat(start_date)
    settlement_dates = [base_date + datetime.timedelta(days=i) for i in range(days)]

    all_biller_rows: list[dict[str, Any]] = []
    all_bank_mutations: list[dict[str, Any]] = []
    all_voucherhub_rows: list[dict[str, Any]] = []
    total_oltp_rows = 0

    for day_idx, s_date in enumerate(settlement_dates):
        date_str = s_date.isoformat()
        compact_date = date_str.replace("-", "")
        rng = random.Random(f"TELCOPAY-SEED-{date_str}")

        active_skus = _resolve_active_skus_for_date(all_products, s_date)
        telcopay_count = max(1, int(rows_per_day * 0.80))
        voucherhub_count = max(1, rows_per_day - telcopay_count)

        # 3a. Partner Prepaid Top-Ups (BNV & FCSB) + Biller Inventory Replenishments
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

        for topup in partner_topups:
            client.record_partner_topup(
                partner_code=topup["partner_code"],
                bank_code=topup["bank_code"],
                amount=topup["amount"],
                idempotency_key=f"IDEM-{topup['reference_id']}",
                effective_date=s_date,
                organization_code=topup["organization_code"],
                reference_id=topup["reference_id"],
            )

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

        with client.engine.begin() as conn:
            for rep in biller_replenishments:
                client.record_biller_topup(
                    biller_code=rep["biller_code"],
                    bank_code=rep["bank_code"],
                    amount=rep["amount"],
                    idempotency_key=f"IDEM-{rep['reference_id']}",
                    effective_date=s_date,
                    reference_id=rep["reference_id"],
                )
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
                        "sdate": s_date,
                        "biller": rep["biller_code"],
                        "bank": rep["bank_code"],
                        "ref": rep["reference_id"],
                        "amt": rep["amount"],
                    },
                )

        # 3b. Generate Source 1 (TelcoPay OLTP Transactions) & post to Ledger in a single day transaction
        # Pareto (80/20 Power-Law) Partner Volume Weights, Customer Affinity Corridors, and 80/15/5 SKU Weights
        partner_weight_map = {
            "PTR_ECOMM_01": 0.26,  # ShopAgora Marketplace (26%)
            "PTR_WALLET_02": 0.20, # PocketPay E-Wallet (20%)
            "PTR_MART_07": 0.15,   # MiniMart Retail Mock (15%)
            "PTR_REMIT_03": 0.12,  # QuickSwitch Remit (12%)
            "PTR_SWITCH_08": 0.10, # SwitchNet B2B Gateway (10%)
            "PTR_OTA_04": 0.08,    # SkyBook Travel OTA (8%)
            "PTR_COOP_05": 0.05,   # Koperasi Mitra Simulasi (5%)
            "PTR_BRANCH_06": 0.04, # TelcoPay Regional West (4%)
        }
        telcopay_partner_weights = [
            partner_weight_map.get(str(p["partner_code"]), 0.05) for p in telcopay_partners
        ]

        partner_customer_affinity = {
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
                ("CUST-PTR_REMIT_03-2", "QuickSwitch Interbank Topup", 0.15),
            ],
            "PTR_OTA_04": [
                ("CUST-PTR_OTA_04", "SkyBook Travel OTA", 0.90),
                ("CUST-PTR_OTA_04-2", "SkyBook Roaming & Lifestyle", 0.10),
            ],
            "PTR_COOP_05": [
                ("CUST-PTR_COOP_05", "Koperasi Mitra Simulasi", 0.75),
                ("CUST-PTR_COOP_05-2", "Koperasi Mitra Cabang Timur", 0.15),
                ("CUST-PTR_COOP_05-3", "Koperasi Mitra Cabang Barat", 0.10),
            ],
            "PTR_BRANCH_06": [
                ("CUST-PTR_BRANCH_06", "TelcoPay Regional West", 0.60),
                ("CUST-PTR_BRANCH_06-2", "Mitra Distribusi Regional 1", 0.25),
                ("CUST-PTR_BRANCH_06-3", "Mitra Distribusi Regional 2", 0.15),
            ],
            "PTR_MART_07": [
                ("CUST-PTR_MART_07", "MiniMart Retail Mock", 0.80),
                ("CUST-PTR_MART_07-2", "MiniMart Express 24H", 0.20),
            ],
            "PTR_SWITCH_08": [
                ("CUST-PTR_SWITCH_08", "SwitchNet B2B Gateway", 0.75),
                ("CUST-PTR_SWITCH_08-2", "SwitchNet Host2Host Node 2", 0.25),
            ],
        }

        hero_sku_codes = {
            "TP-PULSA-5K", "TP-PULSA-10K", "TP-PULSA-25K", "TP-PULSA-50K",
            "TP-DATA-1GB", "TP-DATA-5GB", "TP-DATA-10GB", "CW-PULSA-25K",
        }
        secondary_sku_codes = {
            "TP-PULSA-100K", "TP-DATA-25GB", "CW-DATA-10GB", "TP-DIGI-STREAM", "TP-DIGI-GAME",
        }
        sku_pareto_weights = [
            0.10 if str(s["sku_code"]) in hero_sku_codes
            else (0.03 if str(s["sku_code"]) in secondary_sku_codes else 0.025)
            for s in active_skus
        ]

        day_oltp_rows: list[dict[str, Any]] = []
        day_ledger_batch: list[dict[str, Any]] = []
        for idx in range(1, telcopay_count + 1):
            if days == 1:
                # Guarantee coverage of both V1 and V2 SCD2 records intra-day on single-day runs
                if idx == 1:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_ECOMM_01")
                    sku = next(s for s in active_skus if s["sku_code"] == "TP-DATA-10GB")
                    hour, minute, second = 9, 15, 0
                elif idx == 2:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_MART_07")
                    sku = next(s for s in active_skus if s["sku_code"] == "CW-PULSA-25K")
                    hour, minute, second = 10, 20, 0
                elif idx == 3:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_SWITCH_08")
                    sku = next(s for s in active_skus if s["sku_code"] == "TP-PULSA-50K")
                    hour, minute, second = 11, 30, 0
                elif idx == 4:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_ECOMM_01")
                    sku = next(s for s in active_skus if s["sku_code"] == "TP-DATA-10GB")
                    hour, minute, second = 16, 30, 0
                else:
                    partner = rng.choices(telcopay_partners, weights=telcopay_partner_weights, k=1)[0]
                    sku = rng.choices(active_skus, weights=sku_pareto_weights, k=1)[0]
                    hour = rng.randint(6, 22)
                    minute = rng.randint(0, 59)
                    second = rng.randint(0, 59)
            else:
                # Guarantee deterministic coverage of TP-DATA-10GB and ShopAgora (PTR_ECOMM_01) for SCD2 tests
                if idx == 1:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_ECOMM_01")
                    sku = next(s for s in active_skus if s["sku_code"] == "TP-DATA-10GB")
                elif idx == 2:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_MART_07")
                    sku = next(s for s in active_skus if s["sku_code"] == "CW-PULSA-25K")
                elif idx == 3:
                    partner = next(p for p in telcopay_partners if p["partner_code"] == "PTR_SWITCH_08")
                    sku = next(s for s in active_skus if s["sku_code"] == "TP-PULSA-50K")
                else:
                    partner = rng.choices(telcopay_partners, weights=telcopay_partner_weights, k=1)[0]
                    sku = rng.choices(active_skus, weights=sku_pareto_weights, k=1)[0]
                hour = rng.randint(6, 22)
                minute = rng.randint(0, 59)
                second = rng.randint(0, 59)

            ts_str = f"{date_str} {hour:02d}:{minute:02d}:{second:02d}"
            sku = _resolve_sku_for_timestamp(all_products, str(sku["sku_code"]), ts_str)

            p_code = str(partner["partner_code"])
            aff_corridors = partner_customer_affinity.get(
                p_code, [(f"CUST-{p_code}", str(partner["partner_name"]), 1.0)]
            )
            cust_id, cust_name, _ = rng.choices(
                aff_corridors, weights=[c[2] for c in aff_corridors], k=1
            )[0]

            tx_id = f"TP-{compact_date}-{idx:06d}"
            denom = Decimal(str(sku["denom_idr"]))
            hpp = Decimal(str(sku["hpp_biller"]))
            sell_price = Decimal(str(sku["harga_jual"]))
            mitra_fee = ((sell_price - hpp) * Decimal("0.25")).quantize(Decimal("0.01"))

            day_ledger_batch.append(
                {
                    "tx_id": tx_id,
                    "organization_code": "TELCOPAY",
                    "gross_sell_amount": sell_price,
                    "wholesale_cost_hpp": hpp,
                    "idempotency_key": f"IDEM-TP-SALE-{tx_id}",
                    "effective_date": s_date,
                    "partner_code": str(partner["partner_code"]),
                    "biller_code": str(sku["biller_code"]),
                }
            )

            day_oltp_rows.append(
                {
                    "tx_id": tx_id,
                    "transaction_id": tx_id,
                    "reference_number": f"REF-{tx_id}",
                    "transaction_timestamp": ts_str,
                    "transaction_date": s_date,
                    "organization_code": "TELCOPAY",
                    "partner_id": str(partner["partner_code"]),
                    "partner_name": str(partner["partner_name"]),
                    "customer_id": cust_id,
                    "customer_name": cust_name,
                    "biller_code": str(sku["biller_code"]),
                    "msisdn": f"62811{rng.randint(10000000, 99999999)}",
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
                    "voucher_code": f"TPSN-{compact_date}-{idx:06d}",
                    "source_system": "SYNTHETIC",
                }
            )

        seed_chunk = 25_000
        for start in range(0, len(day_ledger_batch), seed_chunk):
            end = start + seed_chunk
            chunk_jids = client.record_telco_sale_clearing_batch(day_ledger_batch[start:end])
            for row_dict, j_id in zip(day_oltp_rows[start:end], chunk_jids):
                row_dict["ledger_journal_id"] = j_id

        if imperfection_rate > 0.0:
            num_imp = max(1, int(telcopay_count * imperfection_rate))
            for imp_i in range(num_imp):
                bad_id = f"TP-IMP-{compact_date}-{imp_i+1:04d}"
                day_oltp_rows.append(
                    {
                        "tx_id": bad_id,
                        "transaction_id": bad_id,
                        "reference_number": f"REF-{bad_id}",
                        "transaction_timestamp": f"{date_str} 12:00:00",
                        "transaction_date": s_date,
                        "organization_code": "TELCOPAY",
                        "partner_id": str(partner["partner_code"]),
                        "partner_name": str(partner["partner_name"]),
                        "customer_id": cust_id,
                        "customer_name": cust_name,
                        "biller_code": str(sku["biller_code"]),
                        "msisdn": f"62811{rng.randint(10000000, 99999999)}",
                        "product_code": "",
                        "product_name": "Malformed Traffic Record",
                        "product_category": "UNKNOWN",
                        "amount": Decimal("0.00"),
                        "customer_price": Decimal("0.00"),
                        "hpp": Decimal("0.00"),
                        "wholesale_cost_hpp": Decimal("0.00"),
                        "mitra_fee": Decimal("0.00"),
                        "status_code": "99",
                        "status": "FAILED",
                        "source_sheet_status": "FAILED_VALIDATION",
                        "source_file_origin": "TELCOPAY_OLTP_CDC",
                        "voucher_code": "",
                        "ledger_journal_id": None,
                        "source_system": "SYNTHETIC",
                    }
                )

        if inject_dirty_rows:
            # Inject 2 Gate-1 structural failure rows (rejected by silver, caught in quarantine.input_failures)
            day_oltp_rows.append(
                {
                    "tx_id": f"TP-FAULT-G1-{compact_date}-01",
                    "transaction_id": f"TP-FAULT-G1-{compact_date}-01",
                    "reference_number": f"REF-G1-01-{compact_date}",
                    "transaction_timestamp": f"{date_str} 10:00:00",
                    "transaction_date": s_date,
                    "organization_code": "TELCOPAY",
                    "partner_id": "PTR_ECOMM_01",
                    "partner_name": "ShopAgora Marketplace",
                    "customer_id": "CUST-PTR_ECOMM_01",
                    "customer_name": "ShopAgora Marketplace",
                    "biller_code": "BILLER_CORETELCO",
                    "msisdn": "628110000001",
                    "product_code": "TP-PULSA-15K",
                    "product_name": "Telco Airtime 15K",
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
                }
            )
            day_oltp_rows.append(
                {
                    "tx_id": f"TP-FAULT-G1-{compact_date}-02",
                    "transaction_id": f"TP-FAULT-G1-{compact_date}-02",
                    "reference_number": f"REF-G1-02-{compact_date}",
                    "transaction_timestamp": f"{date_str} 10:05:00",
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
                }
            )
            # Inject 2 Gate-2 dimensional failure rows (passes Gate 1, caught in quarantine.transformation_failures)
            day_oltp_rows.append(
                {
                    "tx_id": f"TP-FAULT-G2-{compact_date}-01",
                    "transaction_id": f"TP-FAULT-G2-{compact_date}-01",
                    "reference_number": f"REF-G2-01-{compact_date}",
                    "transaction_timestamp": f"{date_str} 11:00:00",
                    "transaction_date": s_date,
                    "organization_code": "TELCOPAY",
                    "partner_id": "PTR_ECOMM_01",
                    "partner_name": "ShopAgora Marketplace",
                    "customer_id": "CUST-PTR_ECOMM_01",
                    "customer_name": "ShopAgora Marketplace",
                    "biller_code": "BILLER_CORETELCO",
                    "msisdn": "628110000003",
                    "product_code": "TP-UNMAPPED-PROMO-99K",
                    "product_name": "Unregistered Promotional Bundle 99K",
                    "product_category": "SPECIAL",
                    "amount": Decimal("99000.00"),
                    "customer_price": Decimal("100000.00"),
                    "hpp": Decimal("95000.00"),
                    "wholesale_cost_hpp": Decimal("95000.00"),
                    "mitra_fee": Decimal("0.00"),
                    "status_code": "00",
                    "status": "SUCCESS",
                    "source_sheet_status": "SUCCESS",
                    "source_file_origin": "TELCOPAY_OLTP_CDC",
                    "voucher_code": "",
                    "ledger_journal_id": None,
                }
            )
            day_oltp_rows.append(
                {
                    "tx_id": f"TP-FAULT-G2-{compact_date}-02",
                    "transaction_id": f"TP-FAULT-G2-{compact_date}-02",
                    "reference_number": f"REF-G2-02-{compact_date}",
                    "transaction_timestamp": f"{date_str} 11:05:00",
                    "transaction_date": s_date,
                    "organization_code": "TELCOPAY",
                    "partner_id": "PTR_UNKNOWN_99",
                    "partner_name": "Unknown Shadow Aggregator",
                    "customer_id": "CUST-PTR_UNKNOWN_99",
                    "customer_name": "Unknown Shadow Aggregator",
                    "biller_code": "BILLER_CORETELCO",
                    "msisdn": "628110000004",
                    "product_code": "TP-PULSA-10K",
                    "product_name": "CoreTelco Airtime 10K",
                    "product_category": "PULSA",
                    "amount": Decimal("10500.00"),
                    "customer_price": Decimal("10000.00"),
                    "hpp": Decimal("9800.00"),
                    "wholesale_cost_hpp": Decimal("9800.00"),
                    "mitra_fee": Decimal("0.00"),
                    "status_code": "00",
                    "status": "SUCCESS",
                    "source_sheet_status": "SUCCESS",
                    "source_file_origin": "TELCOPAY_OLTP_CDC",
                    "voucher_code": "",
                    "ledger_journal_id": None,
                }
            )

        tx_insert_stmt = text(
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
            """
        )
        for start in range(0, len(day_oltp_rows), seed_chunk):
            with client.engine.begin() as conn:
                conn.execute(tx_insert_stmt, day_oltp_rows[start : start + seed_chunk])
        total_oltp_rows += len(day_oltp_rows)

        # 3c. Generate Source 5 (VoucherHub Reseller CSV) & post to Ledger
        _, vh_rows = generate_voucherhub_csv(
            settlement_date=s_date,
            rows_count=voucherhub_count,
            active_skus=active_skus,
            ledger_client=client,
            all_products=all_products,
        )
        all_voucherhub_rows.extend(vh_rows)

        # 3d. Generate Source 3 (CoreTelco Biller Settlement CSV) across TELCOPAY + VOUCHERHUB
        clean_telcopay_fulfilled = [
            r for r in day_oltp_rows if not str(r.get("tx_id", "")).startswith("TP-FAULT-")
        ]
        combined_fulfilled = clean_telcopay_fulfilled + [
            {
                "tx_id": r["tx_id"],
                "voucher_code": r["voucher_serial"],
                "msisdn": r["msisdn"],
                "product_code": r["product_code"],
                "wholesale_cost_hpp": r["wholesale_cost_hpp"],
                "transaction_timestamp": r["transaction_timestamp"],
                "source_sheet_status": r["source_sheet_status"],
            }
            for r in vh_rows
        ]
        # Apply anomaly mode on the last settlement day (or all days if only 1 day)
        day_anomaly = mode if (day_idx == len(settlement_dates) - 1) else "NONE"
        _, biller_rows = generate_biller_settlement_csv(
            settlement_date=s_date,
            fulfilled_transactions=combined_fulfilled,
            anomaly_mode=day_anomaly,
        )
        all_biller_rows.extend(biller_rows)

        # 3e. Generate Source 4 (BNV Indonesian & FCSB English MCM Bank Statements)
        bank_res = generate_bank_mutation_csvs(
            settlement_date=s_date,
            partner_topups=partner_topups,
            biller_replenishments=biller_replenishments,
            anomaly_mode=day_anomaly,
        )
        all_bank_mutations.extend(bank_res["normalized_mutations"])

    ch_counts: dict[str, int] = {}
    if sync_clickhouse:
        logger.info("Step 6/6: Synchronizing all 5 sources into ClickHouse `raw.*` schema...")
        ch_counts = sync_all_sources_to_clickhouse_raw(
            db_url=db_url,
            preserve_audit_history=preserve_audit_history,
            append_mode=append_mode,
            target_dates=[d.isoformat() for d in settlement_dates],
        )
        logger.info("ClickHouse `raw.*` row counts: %s", ch_counts)

    return {
        "days": days,
        "rows_per_day": rows_per_day,
        "anomaly_mode": mode,
        "settlement_dates": [d.isoformat() for d in settlement_dates],
        "oltp_transactions_seeded": total_oltp_rows,
        "voucherhub_rows_seeded": len(all_voucherhub_rows),
        "biller_settlement_rows_seeded": len(all_biller_rows),
        "bank_mutations_seeded": len(all_bank_mutations),
        "minio_lookup_export": lookup_export_res,
        "clickhouse_raw_counts": ch_counts,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="TelcoPay Lakehouse - Unified 5-Source & Double-Entry Ledger Seeder"
    )
    parser.add_argument("--days", type=int, default=3, help="Number of settlement days to seed (default: 3)")
    parser.add_argument(
        "--rows-per-day",
        type=int,
        default=500,
        help="Total fulfilled transactions per day across TELCOPAY + VOUCHERHUB (default: 500)",
    )
    parser.add_argument(
        "--anomaly-mode",
        choices=ANOMALY_MODES,
        default="NONE",
        help="Cross-system anomaly injection mode (default: NONE)",
    )
    parser.add_argument(
        "--start-date",
        default="2026-06-01",
        help="Start settlement date YYYY-MM-DD (default: 2026-06-01)",
    )
    parser.add_argument(
        "--inject-dirty-rows",
        action="store_true",
        help="Inject Gate 1 & Gate 2 quarantined dirty rows into raw feeds",
    )
    parser.add_argument(
        "--preserve-audit-history",
        action="store_true",
        help="Preserve existing records in quarantine.audit_eod_reconciliation",
    )
    parser.add_argument(
        "--append",
        action="store_true",
        help="Append new settlement dates without dropping existing PostgreSQL ledger tables or truncating ClickHouse raw",
    )
    parser.add_argument(
        "--skip-clickhouse",
        action="store_true",
        help="Skip syncing to ClickHouse raw.* tables",
    )
    parser.add_argument(
        "--imperfection-rate",
        type=float,
        default=0.0,
        help="Rate of realistic synthetic imperfections to inject into raw traffic (default: 0.0)",
    )
    args = parser.parse_args(argv)

    summary = run_full_multi_source_seed(
        days=args.days,
        rows_per_day=args.rows_per_day,
        anomaly_mode=args.anomaly_mode,
        start_date=args.start_date,
        sync_clickhouse=not args.skip_clickhouse,
        inject_dirty_rows=args.inject_dirty_rows,
        preserve_audit_history=args.preserve_audit_history,
        append_mode=args.append,
        imperfection_rate=args.imperfection_rate,
    )
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())

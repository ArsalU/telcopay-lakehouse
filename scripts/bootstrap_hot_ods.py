"""
scripts/bootstrap_hot_ods.py
============================
TelcoPay Lakehouse - Phase 11 Hot ODS Bootstrap Script.

Sets up:
  1. `ods` Database
  2. In-Memory Dictionaries: `ods.dict_active_products`, `ods.dict_active_partners`
  3. `ods.rt_events_hot` (ReplacingMergeTree + 7-Day TTL)
  4. `ods.live_transactions` & `ods.mv_ods_valid_transactions` (Sub-2s Enrichment)
  5. `ods.live_quarantine_dlq` & `ods.mv_ods_quarantine_dlq` (Split-Stream Hot DLQ)
  6. `ods.live_minute_pulse` & `ods.mv_ods_minute_pulse` (SummingMergeTree Live Pulse)
  7. `gold.vw_unified_transactions` (Virtual Hybrid View: Settled Gold + Live Hot ODS)
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ledger.config import _require_or_local_default
from scripts.seed_multi_source import execute_clickhouse_sql

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [HotODS] - %(message)s")
logger = logging.getLogger("HotODS")


def bootstrap_hot_ods_schema() -> None:
    """Bootstraps all Hot ODS databases, dictionaries, tables, materialized views, and unified views."""
    ch_user = os.getenv("CLICKHOUSE_USER", "default")
    ch_pass = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")

    logger.info("Step 1/6: Ensuring databases `ods`, `raw`, and `gold` exist...")
    execute_clickhouse_sql("CREATE DATABASE IF NOT EXISTS ods")
    execute_clickhouse_sql("CREATE DATABASE IF NOT EXISTS raw")
    execute_clickhouse_sql("CREATE DATABASE IF NOT EXISTS gold")

    logger.info("Step 2/6: Creating In-Memory ClickHouse Dictionaries...")
    # Dictionary 1: Products
    execute_clickhouse_sql(f"""
    CREATE DICTIONARY IF NOT EXISTS ods.dict_active_products
    (
        product_code String,
        product_name String,
        product_type String,
        denom_idr Decimal(18, 2),
        hpp_biller Decimal(18, 2),
        harga_jual Decimal(18, 2),
        biller_code String
    )
    PRIMARY KEY product_code
    SOURCE(CLICKHOUSE(TABLE 'catalog_products' DB 'raw' USER '{ch_user}' PASSWORD '{ch_pass}'))
    LAYOUT(HASHED())
    LIFETIME(MIN 30 MAX 60)
    """)

    # Dictionary 2: Partners & Tiers
    execute_clickhouse_sql(f"""
    CREATE DICTIONARY IF NOT EXISTS ods.dict_active_partners
    (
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
        region String
    )
    PRIMARY KEY partner_code
    SOURCE(CLICKHOUSE(TABLE 'partner_tiers' DB 'raw' USER '{ch_user}' PASSWORD '{ch_pass}'))
    LAYOUT(HASHED())
    LIFETIME(MIN 30 MAX 60)
    """)

    logger.info("Step 3/6: Creating Raw Stream Landing Table `ods.rt_events_hot`...")
    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.rt_events_hot
    (
        tx_id String,
        transaction_id String,
        reference_number String,
        transaction_timestamp DateTime,
        transaction_date Date,
        organization_code LowCardinality(String),
        partner_id String,
        partner_name String,
        customer_id String,
        customer_name String,
        biller_code LowCardinality(String),
        msisdn String,
        product_code String,
        product_name String,
        product_category LowCardinality(String),
        amount Decimal(18, 2),
        customer_price Decimal(18, 2),
        hpp Decimal(18, 2),
        wholesale_cost_hpp Decimal(18, 2),
        mitra_fee Decimal(18, 2),
        status_code LowCardinality(String),
        status LowCardinality(String),
        source_sheet_status LowCardinality(String),
        source_file_origin LowCardinality(String),
        voucher_code String,
        ledger_journal_id String,
        source_system LowCardinality(String) DEFAULT 'SYNTHETIC',
        _ingested_at DateTime DEFAULT now()
    )
    ENGINE = ReplacingMergeTree(_ingested_at)
    PARTITION BY toYYYYMMDD(transaction_date)
    ORDER BY (transaction_date, organization_code, tx_id)
    TTL _ingested_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.rt_events_hot MODIFY TTL _ingested_at + INTERVAL 7 DAY DELETE")

    logger.info("Step 4/6: Creating Enriched Tables & Real-Time Split-Stream Materialized Views...")
    # Destination Table: ods.live_transactions
    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.live_transactions
    (
        tx_id String,
        transaction_id String,
        reference_number String,
        transaction_timestamp DateTime,
        transaction_date Date,
        organization_code LowCardinality(String),
        partner_id String,
        partner_name String,
        customer_id String,
        customer_name String,
        biller_code LowCardinality(String),
        msisdn String,
        product_code String,
        product_name String,
        product_category LowCardinality(String),
        amount Decimal(18, 2),
        customer_price Decimal(18, 2),
        hpp Decimal(18, 2),
        wholesale_cost_hpp Decimal(18, 2),
        mitra_fee Decimal(18, 2),
        resolved_partner_tier LowCardinality(String),
        resolved_tax_treatment LowCardinality(String),
        net_margin_idr Decimal(18, 2),
        status_code LowCardinality(String),
        status LowCardinality(String),
        source_sheet_status LowCardinality(String),
        source_file_origin LowCardinality(String),
        voucher_code String,
        ledger_journal_id String,
        source_system LowCardinality(String) DEFAULT 'SYNTHETIC',
        _ingested_at DateTime DEFAULT now()
    )
    ENGINE = ReplacingMergeTree(_ingested_at)
    PARTITION BY toYYYYMMDD(transaction_date)
    ORDER BY (transaction_date, organization_code, tx_id)
    TTL _ingested_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.live_transactions MODIFY TTL _ingested_at + INTERVAL 7 DAY DELETE")

    # MV 1: ods.mv_ods_valid_transactions -> ods.live_transactions
    execute_clickhouse_sql("DROP VIEW IF EXISTS ods.mv_ods_valid_transactions")
    execute_clickhouse_sql("""
    CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_valid_transactions
    TO ods.live_transactions
    AS
    SELECT
        tx_id,
        transaction_id,
        reference_number,
        transaction_timestamp,
        transaction_date,
        organization_code,
        partner_id,
        dictGetOrDefault('ods.dict_active_partners', 'partner_name', partner_id, partner_name) AS partner_name,
        customer_id,
        customer_name,
        biller_code,
        msisdn,
        product_code,
        dictGetOrDefault('ods.dict_active_products', 'product_name', product_code, product_name) AS product_name,
        product_category,
        amount,
        customer_price,
        hpp,
        wholesale_cost_hpp,
        mitra_fee,
        dictGetOrDefault('ods.dict_active_partners', 'partner_tier', partner_id, 'TIER_STANDARD') AS resolved_partner_tier,
        dictGetOrDefault('ods.dict_active_partners', 'tax_treatment', partner_id, 'NON_TK1') AS resolved_tax_treatment,
        amount - wholesale_cost_hpp - mitra_fee AS net_margin_idr,
        status_code,
        status,
        source_sheet_status,
        source_file_origin,
        source_system,
        voucher_code,
        ledger_journal_id,
        _ingested_at
    FROM ods.rt_events_hot
    WHERE tx_id != ''
      AND amount > 0
      AND customer_price > 0
      AND product_code != ''
      AND organization_code != ''
      AND source_sheet_status = 'SUCCESS'
      AND transaction_date > toDate('1970-01-01')
      AND dictHas('ods.dict_active_products', product_code)
      AND dictHas('ods.dict_active_partners', partner_id)
    """)

    # Destination Table: ods.live_quarantine_dlq
    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.live_quarantine_dlq
    (
        tx_id String,
        transaction_id String,
        reference_number String,
        transaction_timestamp DateTime,
        transaction_date Date,
        organization_code LowCardinality(String),
        partner_id String,
        partner_name String,
        customer_id String,
        customer_name String,
        biller_code LowCardinality(String),
        msisdn String,
        product_code String,
        product_name String,
        amount Decimal(18, 2),
        customer_price Decimal(18, 2),
        error_stage LowCardinality(String),
        error_reasons Array(String),
        source_system LowCardinality(String) DEFAULT 'SYNTHETIC',
        quarantined_at DateTime DEFAULT now()
    )
    ENGINE = ReplacingMergeTree(quarantined_at)
    PARTITION BY toYYYYMMDD(transaction_date)
    ORDER BY (transaction_date, error_stage, tx_id)
    TTL quarantined_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.live_quarantine_dlq MODIFY TTL quarantined_at + INTERVAL 7 DAY DELETE")
    try:
        execute_clickhouse_sql("ALTER TABLE ods.rt_events_hot ADD COLUMN IF NOT EXISTS source_system LowCardinality(String) DEFAULT 'SYNTHETIC'")
        execute_clickhouse_sql("ALTER TABLE ods.live_transactions ADD COLUMN IF NOT EXISTS source_system LowCardinality(String) DEFAULT 'SYNTHETIC'")
        execute_clickhouse_sql("ALTER TABLE ods.live_quarantine_dlq ADD COLUMN IF NOT EXISTS source_system LowCardinality(String) DEFAULT 'SYNTHETIC'")
    except Exception:
        pass

    # MV 2: ods.mv_ods_quarantine_dlq -> ods.live_quarantine_dlq
    execute_clickhouse_sql("DROP VIEW IF EXISTS ods.mv_ods_quarantine_dlq")
    execute_clickhouse_sql("""
    CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_quarantine_dlq
    TO ods.live_quarantine_dlq
    AS
    SELECT
        tx_id,
        transaction_id,
        reference_number,
        transaction_timestamp,
        transaction_date,
        organization_code,
        partner_id,
        partner_name,
        customer_id,
        customer_name,
        biller_code,
        msisdn,
        product_code,
        product_name,
        amount,
        customer_price,
        source_system,
        if(
            tx_id = '' OR amount <= 0 OR customer_price <= 0 OR product_code = '' OR organization_code = '' OR source_sheet_status != 'SUCCESS' OR transaction_date <= toDate('1970-01-01'),
            'HOT_GATE1_SCHEMA',
            'HOT_GATE2_LOOKUP'
        ) AS error_stage,
        if(
            tx_id = '' OR amount <= 0 OR customer_price <= 0 OR product_code = '' OR organization_code = '' OR source_sheet_status != 'SUCCESS' OR transaction_date <= toDate('1970-01-01'),
            arrayFilter(x -> x != '', [
                if(tx_id = '', 'MISSING_TX_ID', ''),
                if(amount <= 0, 'NON_POSITIVE_AMOUNT', ''),
                if(customer_price <= 0, 'NON_POSITIVE_CUSTOMER_PRICE', ''),
                if(transaction_date <= toDate('1970-01-01'), 'MALFORMED_TRANSACTION_DATE', ''),
                if(product_code = '', 'MISSING_PRODUCT_CODE', ''),
                if(organization_code = '', 'MISSING_ORGANIZATION_CODE', ''),
                if(source_sheet_status != 'SUCCESS', 'SOURCE_SHEET_STATUS_FAILED', '')
            ]),
            arrayFilter(x -> x != '', [
                if(NOT dictHas('ods.dict_active_products', product_code), 'UNMAPPED_PRODUCT', ''),
                if(NOT dictHas('ods.dict_active_partners', partner_id), 'UNMAPPED_PARTNER', '')
            ])
        ) AS error_reasons,
        _ingested_at AS quarantined_at
    FROM ods.rt_events_hot
    WHERE tx_id = ''
       OR amount <= 0
       OR customer_price <= 0
       OR product_code = ''
       OR organization_code = ''
       OR source_sheet_status != 'SUCCESS'
       OR transaction_date <= toDate('1970-01-01')
       OR NOT dictHas('ods.dict_active_products', product_code)
       OR NOT dictHas('ods.dict_active_partners', partner_id)
    """)

    logger.info("Step 5/6: Creating Live Minute Pulse SummingMergeTree Table & MV...")
    # Destination Table: ods.live_minute_pulse
    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.live_minute_pulse
    (
        pulse_minute DateTime,
        organization_code LowCardinality(String),
        tx_count UInt64,
        gross_revenue_idr Decimal(18, 2),
        wholesale_hpp_idr Decimal(18, 2),
        net_margin_idr Decimal(18, 2),
        _ingested_at DateTime DEFAULT now()
    )
    ENGINE = SummingMergeTree((tx_count, gross_revenue_idr, wholesale_hpp_idr, net_margin_idr))
    PARTITION BY toYYYYMMDD(pulse_minute)
    ORDER BY (pulse_minute, organization_code)
    TTL _ingested_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.live_minute_pulse MODIFY TTL _ingested_at + INTERVAL 7 DAY DELETE")

    # MV 3: ods.mv_ods_minute_pulse -> ods.live_minute_pulse
    execute_clickhouse_sql("""
    CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_minute_pulse
    TO ods.live_minute_pulse
    AS
    SELECT
        toStartOfMinute(transaction_timestamp) AS pulse_minute,
        organization_code,
        count() AS tx_count,
        sum(amount) AS gross_revenue_idr,
        sum(wholesale_cost_hpp) AS wholesale_hpp_idr,
        sum(amount - wholesale_cost_hpp - mitra_fee) AS net_margin_idr,
        max(_ingested_at) AS _ingested_at
    FROM ods.rt_events_hot
    WHERE tx_id != ''
      AND amount > 0
      AND customer_price > 0
      AND product_code != ''
      AND organization_code != ''
      AND dictHas('ods.dict_active_products', product_code)
      AND dictHas('ods.dict_active_partners', partner_id)
    GROUP BY
        pulse_minute,
        organization_code
    """)

    logger.info("Step 5b/6: Creating Per-Partner Burn Pulse, Balance Snapshots & Runway View...")
    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.live_partner_burn_pulse
    (
        pulse_minute DateTime,
        organization_code LowCardinality(String),
        partner_id String,
        biller_code LowCardinality(String),
        tx_count UInt64,
        gross_revenue_idr Decimal(18, 2),
        wholesale_hpp_idr Decimal(18, 2),
        net_margin_idr Decimal(18, 2),
        _ingested_at DateTime DEFAULT now()
    )
    ENGINE = SummingMergeTree((tx_count, gross_revenue_idr, wholesale_hpp_idr, net_margin_idr))
    PARTITION BY toYYYYMMDD(pulse_minute)
    ORDER BY (pulse_minute, organization_code, partner_id, biller_code)
    TTL _ingested_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.live_partner_burn_pulse MODIFY TTL _ingested_at + INTERVAL 7 DAY DELETE")

    execute_clickhouse_sql("""
    CREATE MATERIALIZED VIEW IF NOT EXISTS ods.mv_ods_partner_burn_pulse
    TO ods.live_partner_burn_pulse
    AS
    SELECT
        toStartOfMinute(transaction_timestamp) AS pulse_minute,
        organization_code,
        partner_id,
        biller_code,
        count() AS tx_count,
        sum(amount) AS gross_revenue_idr,
        sum(wholesale_cost_hpp) AS wholesale_hpp_idr,
        sum(amount - wholesale_cost_hpp - mitra_fee) AS net_margin_idr,
        max(_ingested_at) AS _ingested_at
    FROM ods.rt_events_hot
    WHERE tx_id != ''
      AND amount > 0
      AND customer_price > 0
      AND product_code != ''
      AND organization_code != ''
      AND source_sheet_status = 'SUCCESS'
      AND transaction_date > toDate('1970-01-01')
      AND dictHas('ods.dict_active_products', product_code)
      AND dictHas('ods.dict_active_partners', partner_id)
    GROUP BY
        pulse_minute,
        organization_code,
        partner_id,
        biller_code
    """)

    execute_clickhouse_sql("""
    CREATE TABLE IF NOT EXISTS ods.live_balance_snapshots
    (
        entity_type LowCardinality(String),
        organization_code LowCardinality(String),
        entity_code String,
        account_code LowCardinality(String),
        remaining_balance_idr Decimal(18, 2),
        balance_version UInt64,
        balance_updated_at DateTime,
        _synced_at DateTime DEFAULT now()
    )
    ENGINE = ReplacingMergeTree(_synced_at)
    ORDER BY (entity_type, organization_code, entity_code)
    TTL _synced_at + INTERVAL 7 DAY DELETE
    """)
    execute_clickhouse_sql("ALTER TABLE ods.live_balance_snapshots MODIFY TTL _synced_at + INTERVAL 7 DAY DELETE")

    execute_clickhouse_sql("""
    CREATE OR REPLACE VIEW ods.vw_partner_deposit_runway AS
    WITH
        partner_burn_15m AS (
            SELECT
                'PARTNER' AS entity_type,
                organization_code,
                partner_id AS entity_code,
                toUInt64(sum(tx_count)) AS tx_count_15m,
                sum(gross_revenue_idr) AS burn_15m_idr,
                uniqExact(pulse_minute) AS active_minutes_15m
            FROM ods.live_partner_burn_pulse
            WHERE pulse_minute >= now() - INTERVAL 15 MINUTE
            GROUP BY organization_code, partner_id
        ),
        biller_burn_15m AS (
            SELECT
                'BILLER' AS entity_type,
                'TELCOPAY' AS organization_code,
                CAST(biller_code AS String) AS entity_code,
                toUInt64(sum(tx_count)) AS tx_count_15m,
                sum(wholesale_hpp_idr) AS burn_15m_idr,
                uniqExact(pulse_minute) AS active_minutes_15m
            FROM ods.live_partner_burn_pulse
            WHERE pulse_minute >= now() - INTERVAL 15 MINUTE
            GROUP BY biller_code
        ),
        combined_burn AS (
            SELECT * FROM partner_burn_15m
            UNION ALL
            SELECT * FROM biller_burn_15m
        )
    SELECT
        b.entity_type AS entity_type,
        b.organization_code AS organization_code,
        b.entity_code AS entity_code,
        b.account_code AS account_code,
        b.remaining_balance_idr AS remaining_balance_idr,
        coalesce(burn.tx_count_15m, toUInt64(0)) AS tx_count_15m,
        coalesce(burn.burn_15m_idr, CAST(0 AS Decimal(18, 2))) AS burn_15m_idr,
        coalesce(burn.active_minutes_15m, 0) AS active_minutes_15m,
        round(
            toFloat64(coalesce(burn.burn_15m_idr, 0)) / greatest(toFloat64(coalesce(burn.active_minutes_15m, 0)), 1.0),
            2
        ) AS burn_rate_idr_per_min,
        if(
            coalesce(burn.burn_15m_idr, 0) > 0,
            round(
                toFloat64(b.remaining_balance_idr)
                / if(
                    coalesce(burn.burn_15m_idr, 0) > 0,
                    toFloat64(burn.burn_15m_idr) / greatest(toFloat64(coalesce(burn.active_minutes_15m, 0)), 1.0),
                    1.0
                ),
                1
            ),
            CAST(NULL AS Nullable(Float64))
        ) AS estimated_runway_minutes,
        multiIf(
            coalesce(burn.burn_15m_idr, 0) <= 0, 'IDLE',
            (
                toFloat64(b.remaining_balance_idr)
                / if(
                    coalesce(burn.burn_15m_idr, 0) > 0,
                    toFloat64(burn.burn_15m_idr) / greatest(toFloat64(coalesce(burn.active_minutes_15m, 0)), 1.0),
                    1.0
                )
            ) < 30.0, 'CRITICAL_LOW',
            (
                toFloat64(b.remaining_balance_idr)
                / if(
                    coalesce(burn.burn_15m_idr, 0) > 0,
                    toFloat64(burn.burn_15m_idr) / greatest(toFloat64(coalesce(burn.active_minutes_15m, 0)), 1.0),
                    1.0
                )
            ) < 60.0, 'WARNING_WIRE_NOW',
            'HEALTHY'
        ) AS runway_status,
        b.balance_version AS balance_version,
        b.balance_updated_at AS balance_updated_at,
        b._synced_at AS _synced_at
    FROM ods.live_balance_snapshots AS b FINAL
    LEFT JOIN combined_burn AS burn
      ON b.entity_type = burn.entity_type
     AND b.organization_code = burn.organization_code
     AND b.entity_code = burn.entity_code
    """)

    logger.info("Step 6/6: Creating Virtual Unified Serving View `gold.vw_unified_transactions`...")
    has_gold_fact = (
        execute_clickhouse_sql(
            "SELECT count() FROM system.tables WHERE database = 'gold' AND name = 'fact_transactions'"
        ).strip()
        != "0"
    )

    live_ods_select = """
    SELECT
        tx_id,
        transaction_id,
        reference_number,
        transaction_date,
        transaction_timestamp,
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
        resolved_partner_tier AS resolved_tier,
        resolved_tax_treatment AS tax_treatment,
        amount AS gross_revenue_idr,
        wholesale_cost_hpp,
        mitra_fee,
        net_margin_idr,
        voucher_code,
        ledger_journal_id,
        'LIVE_HOT_ODS' AS serving_layer
    FROM ods.live_transactions FINAL"""

    if has_gold_fact:
        unified_view_sql = f"""
    CREATE OR REPLACE VIEW gold.vw_unified_transactions AS
    SELECT
        tx_id,
        transaction_id,
        reference_number,
        date_key AS transaction_date,
        transaction_timestamp,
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
        resolved_tier,
        tax_treatment,
        gross_revenue_idr,
        wholesale_cost_hpp,
        mitra_fee,
        net_margin_idr,
        voucher_code,
        ledger_journal_id,
        'SETTLED_GOLD' AS serving_layer
    FROM gold.fact_transactions

    UNION ALL
{live_ods_select}
    WHERE tx_id NOT IN (
        SELECT tx_id
        FROM gold.fact_transactions
        WHERE date_key IN (SELECT DISTINCT transaction_date FROM ods.live_transactions)
    )
    """
    else:
        logger.info(
            "Note: `gold.fact_transactions` not yet materialized; creating `gold.vw_unified_transactions` over `ods.live_transactions`."
        )
        unified_view_sql = f"""
    CREATE OR REPLACE VIEW gold.vw_unified_transactions AS
{live_ods_select}
    """

    execute_clickhouse_sql(unified_view_sql)

    logger.info("[SUCCESS] Hot ODS Speed Layer & Virtual Unified Gold View Bootstrapped Successfully!")


if __name__ == "__main__":
    bootstrap_hot_ods_schema()

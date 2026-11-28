"""
telcopay_orchestration/assets/ingestion.py
==========================================
TelcoPay Lakehouse - Zone 1 (`1_ingestion`) Multi-Modal Ingestion Assets.

Defines all 7 Zone 1 software-defined assets:
  1. `source_1_telcopay_oltp_cdc`       -> PostgreSQL `public.transactions` -> ClickHouse `raw.transactions`
  2. `source_1_ledger_postings_cdc`     -> PostgreSQL `postings` + `journal_entries` + `accounts` -> ClickHouse `raw.ledger_postings`
  3. `source_2_master_api_sync`         -> SCD2 Master Products, Partners, Contracts & Topup Confirmations -> ClickHouse `raw.master_*`
  4. `source_3_coretelco_biller_sftp`   -> CoreTelco Carrier SFTP semicolon CSVs -> ClickHouse `raw.biller_settlement`
  5. `source_4_bank_mutations_bnv_fcsb` -> BNV Indonesian & FCSB English MCM bank CSVs -> ClickHouse `raw.bank_mutations`
  6. `source_5_voucherhub_csv`          -> VoucherHub secondary reseller CSVs -> ClickHouse `raw.voucherhub_transactions`
  7. `telcopay_bronze_lookups`          -> MinIO Parquet lookup export (`catalog_products.parquet`, `partner_tiers.parquet`) & `raw.*` sync
"""


import itertools
import logging
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    DailyPartitionsDefinition,
    Output,
    RetryPolicy,
    asset,
)
from sqlalchemy import text

from dlt_ingest.contracts import (
    iter_contract_valid_rows,
    parse_and_validate_file,
    parse_biller_settlement_csv_drop,
    parse_bnv_bank_csv_drop,
    parse_fcsb_bank_csv_drop,
    parse_voucherhub_csv_drop,
    sink_contract_quarantined_rows,
)
from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    extract_and_commit_gate1_failures,
    filter_gate1_failure_rows,
    sync_iceberg_to_clickhouse_raw,
)
from dlt_ingest.manifest import (
    evaluate_manifest_admission,
    record_manifest_entry,
)
from generator.simulators.master_api_service import (
    export_lookups_to_minio,
    fetch_master_contracts,
    fetch_master_partners,
    fetch_master_products,
)
from ledger.client import LedgerClient
from scripts.seed_multi_source import (
    bootstrap_clickhouse_raw_schema,
    execute_clickhouse_sql,
)

logger = logging.getLogger("telcopay.ingestion")

SHOWCASE_TIMEZONE = os.environ.get("SHOWCASE_TIMEZONE", "Asia/Jakarta").strip() or "Asia/Jakarta"
_PARTITIONS_START = (
    os.environ.get("SHOWCASE_PARTITIONS_START_DATE")
    or os.environ.get("SHOWCASE_START_DATE")
    or "2026-06-01"
).strip()
daily_partitions = DailyPartitionsDefinition(start_date=_PARTITIONS_START, timezone=SHOWCASE_TIMEZONE)
REPO_ROOT = Path(os.environ.get("DAGSTER_APP_DIR", Path(__file__).resolve().parents[2]))


def _resolve_cutoff_date(context: AssetExecutionContext) -> str | None:
    """Return active partition YYYY-MM-DD cutoff date when executing a partitioned run."""
    if getattr(context, "has_partition_key", False) and getattr(context, "partition_key", None):
        return str(context.partition_key)
    tags = getattr(context, "run_tags", None) or {}
    part = tags.get("dagster/partition")
    return str(part) if part else None


def _resolve_source1_incremental_cutoff(
    ch_table: str,
    ch_date_col: str,
    pg_date_expr: str,
    cutoff_date: str | None,
) -> tuple[str, dict[str, Any], bool]:
    """
    Scope Source 1 PostgreSQL CDC extraction to only unloaded or target partitions when ClickHouse
    already holds prior partitions (`append=True`), falling back to bounded `<= :cutoff_date`
    initialization when ClickHouse is empty or unavailable.
    """
    if not cutoff_date:
        return "", {}, False

    try:
        raw_stats = execute_clickhouse_sql(
            f"SELECT count(), toString(max({ch_date_col})), countIf({ch_date_col} = toDate('{cutoff_date}')) "
            f"FROM {ch_table}"
        ).strip()
        parts = raw_stats.splitlines()[0].split("\t") if raw_stats else []
        if len(parts) != 3:
            return f"WHERE {pg_date_expr} <= :cutoff_date", {"cutoff_date": cutoff_date}, False
        total_count = int(parts[0])
        max_date = parts[1].strip()
        cutoff_count = int(parts[2])
    except Exception:
        return f"WHERE {pg_date_expr} <= :cutoff_date", {"cutoff_date": cutoff_date}, False

    if total_count <= 0:
        return f"WHERE {pg_date_expr} <= :cutoff_date", {"cutoff_date": cutoff_date}, False

    if cutoff_count == 0:
        if max_date < cutoff_date:
            return (
                f"WHERE {pg_date_expr} > :after_date AND {pg_date_expr} <= :cutoff_date",
                {"after_date": max_date, "cutoff_date": cutoff_date},
                True,
            )
        return f"WHERE {pg_date_expr} = :cutoff_date", {"cutoff_date": cutoff_date}, True

    if total_count == cutoff_count:
        return f"WHERE {pg_date_expr} <= :cutoff_date", {"cutoff_date": cutoff_date}, False

    execute_clickhouse_sql(
        f"ALTER TABLE {ch_table} DELETE WHERE {ch_date_col} = toDate('{cutoff_date}') SETTINGS mutations_sync = 1"
    )
    return f"WHERE {pg_date_expr} = :cutoff_date", {"cutoff_date": cutoff_date}, True


@dataclass(frozen=True)
class _CsvDropSourceSpec:
    source_name: str
    directory: Path
    glob_patterns: tuple[str, ...]
    parser_fn: Callable[[Path], Any]
    allow_restatement: bool
    stream_contract: str | None = None


def _safe_current_snapshot(iceberg_table: str) -> tuple[int, int, str]:
    """Best-effort lookup of existing Iceberg snapshot id, file count, and manifest location."""
    try:
        from dlt_ingest.iceberg_catalog import get_iceberg_catalog

        cat = get_iceberg_catalog()
        ident = f"bronze.{iceberg_table}"
        if not cat.table_exists(ident):
            return 0, 0, ""
        snap = cat.load_table(ident).current_snapshot()
        if snap is None:
            return 0, 0, ""
        return int(snap.snapshot_id), 0, str(getattr(snap, "manifest_list", "") or "")
    except Exception:
        return 0, 0, ""


def _ingest_csv_drop_specs(
    context: AssetExecutionContext,
    *,
    specs: list[_CsvDropSourceSpec],
    iceberg_table: str,
    ch_table: str,
    default_record_revision: bool = False,
) -> Output[dict[str, Any]]:
    """
    Shared Zone 1 CSV contract-validation and manifest-admission ingestion helper.

    - Ignores files dated strictly after the active partition `cutoff_date` (real-clock safety).
    - Preserves prior days when new days arrive (`append=True`).
    - Skips Bronze/ClickHouse writes on pure `NOOP` redelivery runs instead of wiping history.
    - Rebuilds cleanly from all valid on-disk files <= cutoff when a `RESTATEMENT` is admitted.
    """
    bootstrap_clickhouse_raw_schema()
    cutoff_date = _resolve_cutoff_date(context)

    total_files = 0
    admitted_files = 0
    noop_files = 0
    has_restatement = False
    file_batches: list[tuple[str, list[dict[str, Any]] | tuple[Path, str], int]] = []
    pending_published: list[dict[str, Any]] = []

    for spec in specs:
        matched: set[Path] = set()
        for pat in spec.glob_patterns:
            matched.update(spec.directory.glob(pat))

        for csv_file in sorted(matched):
            if spec.stream_contract:
                res = parse_and_validate_file(csv_file, spec.stream_contract, collect_valid=False)
                valid_count = max(res.row_count - len(res.quarantined_rows), 0) if res.is_valid else 0
                batch_payload: list[dict[str, Any]] | tuple[Path, str] = (csv_file, spec.stream_contract)
            else:
                res = spec.parser_fn(csv_file)
                valid_count = len(res.valid_rows)
                batch_payload = res.valid_rows

            if cutoff_date and res.file_date and res.file_date > cutoff_date:
                context.log.info(
                    "Skipping %s (file_date=%s > cutoff_date=%s)",
                    csv_file.name,
                    res.file_date,
                    cutoff_date,
                )
                continue

            total_files += 1
            if not res.is_valid:
                context.log.warning(
                    "File %s rejected by boundary contract (%s): %s",
                    csv_file.name,
                    spec.source_name,
                    res.rejection_reason,
                )
                record_manifest_entry(
                    source=spec.source_name,
                    file_name=csv_file.name,
                    file_date=res.file_date or "1970-01-01",
                    sha256=res.file_sha256,
                    row_count=res.row_count,
                    trailer_count=res.trailer_count,
                    status="REJECTED",
                    reason=res.rejection_reason or "contract_violation",
                )
                continue

            admission = evaluate_manifest_admission(
                source=spec.source_name,
                file_name=csv_file.name,
                file_date=res.file_date,
                sha256=res.file_sha256,
                row_count=res.row_count,
                trailer_count=res.trailer_count,
                allow_restatement=spec.allow_restatement,
            )
            if admission.action == "REJECT":
                context.log.warning("File %s rejected by manifest: %s", csv_file.name, admission.reason)
                continue
            if admission.action == "NOOP":
                noop_files += 1
                if default_record_revision and isinstance(batch_payload, list):
                    for row in batch_payload:
                        row.setdefault("record_revision", 0)
                file_batches.append(("NOOP", batch_payload, valid_count))
                del res
                context.log.info("Duplicate delivery for %s: skipping without staging writes.", csv_file.name)
                continue

            if admission.action == "RESTATEMENT":
                has_restatement = True
            if res.quarantined_rows:
                sink_contract_quarantined_rows(spec.source_name, csv_file.name, res.quarantined_rows)
            if default_record_revision and isinstance(batch_payload, list):
                for row in batch_payload:
                    row.setdefault("record_revision", 0)

            admitted_files += 1
            file_batches.append((admission.action, batch_payload, valid_count))
            meta = {
                "source": spec.source_name,
                "file_name": csv_file.name,
                "file_date": res.file_date,
                "sha256": res.file_sha256,
                "row_count": valid_count,
                "trailer_count": res.trailer_count,
                "reason": res.drift_note or admission.reason or "ingested_successfully",
            }
            del res
            record_manifest_entry(status="VALIDATED", **meta)
            pending_published.append(meta)

    if admitted_files == 0 and noop_files > 0:
        total_noop_records = sum(cnt for _, _, cnt in file_batches)
        file_batches.clear()
        snap_id, file_cnt, manifest_loc = _safe_current_snapshot(iceberg_table)
        context.log.info(
            "All %d drops for %s already published (NOOP); preserving existing bronze.%s and %s.",
            noop_files,
            ch_table,
            iceberg_table,
            ch_table,
        )
        return Output(
            value={
                "files": total_files,
                "admitted_files": 0,
                "rows_synced": 0,
                "iceberg_snapshot_id": snap_id,
            },
            metadata={
                "files": total_files,
                "admitted_files": 0,
                "noop_files": noop_files,
                "rows_synced": 0,
                "total_records": total_noop_records,
                "parquet_file_count": file_cnt,
                "table": ch_table,
                "iceberg_table": f"bronze.{iceberg_table}",
                "iceberg_snapshot_id": snap_id,
                "manifest_uri": manifest_loc,
                "iceberg_manifest": manifest_loc,
            },
        )

    use_append = (admitted_files > 0) and (noop_files > 0) and (not has_restatement)
    kept_items = [
        (payload, cnt)
        for action, payload, cnt in file_batches
        if not (use_append and action == "NOOP")
    ]
    file_batches.clear()
    rows_to_write_count = sum(cnt for _, cnt in kept_items)

    def _drain_kept_batches() -> Iterator[dict[str, Any]]:
        while kept_items:
            payload, _ = kept_items.pop(0)
            if isinstance(payload, tuple):
                csv_path, contract_name = payload
                yield from iter_contract_valid_rows(
                    csv_path,
                    contract_name,
                    default_record_revision=default_record_revision,
                )
            else:
                yield from payload
                payload.clear()

    receipt = commit_rows_to_iceberg("bronze", iceberg_table, _drain_kept_batches(), append=use_append)
    sync_iceberg_to_clickhouse_raw("bronze", iceberg_table, ch_table, receipt=receipt, append=use_append)
    for meta in pending_published:
        record_manifest_entry(status="PUBLISHED", **meta)

    context.log.info(
        "Ingested %d rows from %d drops (append=%s, restatement=%s) into Iceberg bronze.%s (snapshot_id=%d) and synced %s",
        rows_to_write_count,
        admitted_files,
        use_append,
        has_restatement,
        iceberg_table,
        receipt.snapshot_id,
        ch_table,
    )
    return Output(
        value={
            "files": total_files,
            "admitted_files": admitted_files,
            "rows_synced": rows_to_write_count,
            "iceberg_snapshot_id": receipt.snapshot_id,
        },
        metadata={
            "files": total_files,
            "admitted_files": admitted_files,
            "noop_files": noop_files,
            "rows_synced": rows_to_write_count,
            "total_records": receipt.row_count,
            "parquet_file_count": len(receipt.data_files),
            "table": ch_table,
            "iceberg_table": f"bronze.{iceberg_table}",
            "iceberg_snapshot_id": receipt.snapshot_id,
            "manifest_uri": receipt.manifest_list_location,
            "iceberg_manifest": receipt.manifest_list_location,
        },
    )


def _require_or_local_default(var_name: str, local_default: str) -> str:
    """Return env var value, falling back to local default strictly when TELCOPAY_ENV == 'local'."""
    val = os.environ.get(var_name)
    if val:
        return val
    if os.environ.get("TELCOPAY_ENV", "local") == "local":
        return local_default
    raise RuntimeError(f"Missing required secret {var_name} when TELCOPAY_ENV != 'local'")


def get_postgres_credentials() -> str:
    """Resolve PostgreSQL connection string with environment fallbacks (G-03)."""
    if "SOURCES__POSTGRES__CREDENTIALS" in os.environ:
        return os.environ["SOURCES__POSTGRES__CREDENTIALS"]
    if "OLTP_DB_URL" in os.environ:
        return os.environ["OLTP_DB_URL"]

    user = os.environ.get("POSTGRES_USER", "oltp_admin")
    password = _require_or_local_default("POSTGRES_PASSWORD", "oltp_secret")
    host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
    port = os.environ.get("POSTGRES_PORT", "5434")
    db = os.environ.get("POSTGRES_DB", "telcopay_oltp")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


@asset(
    name="ods_live_transactions",
    group_name="1_ingestion",
    description="Near Real-Time Hot ODS Speed Layer (`ods.live_transactions` & `ods.live_quarantine_dlq`) feeding Source 1 EOD Iceberg compaction.",
)
def ods_live_transactions(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    from scripts.bootstrap_hot_ods import bootstrap_hot_ods_schema
    bootstrap_hot_ods_schema()
    valid_cnt = int(execute_clickhouse_sql("SELECT count() FROM ods.live_transactions FINAL") or "0")
    dlq_cnt = int(execute_clickhouse_sql("SELECT count() FROM ods.live_quarantine_dlq FINAL") or "0")
    pulse_cnt = int(execute_clickhouse_sql("SELECT count() FROM ods.live_minute_pulse") or "0")
    summary = {
        "ods_live_valid_rows": valid_cnt,
        "ods_hot_dlq_rows": dlq_cnt,
        "ods_pulse_buckets": pulse_cnt,
    }
    context.log.info("Observed Hot ODS Speed Layer state: %s", summary)
    return Output(
        value=summary,
        metadata={
            **summary,
            "ttl_retention": "7 DAYS",
            "target_table": "ods.live_transactions",
        },
    )


PG_STREAM_CHUNK_SIZE = 25_000


def _iter_postgres_chunks(
    client: LedgerClient,
    sql_text: str,
    params: dict[str, Any],
    chunk_size: int = PG_STREAM_CHUNK_SIZE,
) -> tuple[list[dict[str, Any]] | None, Iterator[list[dict[str, Any]]]]:
    """
    Open a bounded server-side PostgreSQL cursor (`stream_results=True`) and yield chunks
    of at most `chunk_size` rows. Eagerly fetches `first_chunk` so SQL execution is guaranteed
    before Iceberg streaming begins while keeping heap memory bounded.
    """

    def _chunk_generator() -> Iterator[list[dict[str, Any]]]:
        with client.engine.connect() as conn:
            stream_conn = (
                conn.execution_options(stream_results=True, max_row_buffer=chunk_size)
                if hasattr(conn, "execution_options")
                else conn
            )
            result = stream_conn.execute(text(sql_text), params).mappings()
            if hasattr(result, "partitions"):
                for part in result.partitions(chunk_size):
                    if part:
                        yield [dict(r) for r in part]
            else:
                all_rows = [dict(r) for r in result.all()]
                for start_idx in range(0, len(all_rows), chunk_size):
                    chunk = all_rows[start_idx : start_idx + chunk_size]
                    if chunk:
                        yield chunk

    gen = _chunk_generator()
    first_chunk = next(gen, None)
    return first_chunk, gen


@asset(
    name="source_1_telcopay_oltp_cdc",
    group_name="1_ingestion",
    deps=[ods_live_transactions],
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 1: Syncs TelcoPay Core OLTP transactions (`public.transactions`) into ClickHouse `raw.transactions`.",
)
def source_1_telcopay_oltp_cdc(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    bootstrap_clickhouse_raw_schema()
    cutoff_date = _resolve_cutoff_date(context)
    where_sql, params, use_append = _resolve_source1_incremental_cutoff(
        "raw.transactions",
        "transaction_date",
        "transaction_date",
        cutoff_date,
    )
    sql_text = f"""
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
            COALESCE(ledger_journal_id::text, '') AS ledger_journal_id,
            0 AS is_deleted
        FROM public.transactions
        {where_sql}
    """
    client = LedgerClient(db_url=get_postgres_credentials())
    first_chunk, rest_chunks = _iter_postgres_chunks(client, sql_text, params)
    g1_failures: list[dict[str, Any]] = []

    def _stream_oltp_rows() -> Iterator[dict[str, Any]]:
        if not first_chunk:
            return
        for chunk in itertools.chain([first_chunk], rest_chunks):
            g1_failures.extend(filter_gate1_failure_rows(chunk))
            yield from chunk

    receipt = commit_rows_to_iceberg("bronze", "transactions", _stream_oltp_rows(), append=use_append)
    if not (use_append and receipt.row_count == 0):
        sync_iceberg_to_clickhouse_raw(
            "bronze",
            "transactions",
            "raw.transactions",
            receipt=receipt,
            append=use_append,
        )
    _, g1_receipt = extract_and_commit_gate1_failures(g1_failures, append=use_append)
    context.log.info(
        "Synced %d rows to Iceberg bronze.transactions (snapshot_id=%d, files=%d) and reloaded raw.transactions",
        receipt.row_count,
        receipt.snapshot_id,
        len(receipt.data_files),
    )
    return Output(
        value={"rows_synced": receipt.row_count, "iceberg_snapshot_id": receipt.snapshot_id},
        metadata={
            "rows_synced": receipt.row_count,
            "total_records": receipt.row_count,
            "parquet_file_count": len(receipt.data_files),
            "table": "raw.transactions",
            "iceberg_table": "bronze.transactions",
            "iceberg_snapshot_id": receipt.snapshot_id,
            "manifest_uri": receipt.manifest_list_location,
            "iceberg_manifest": receipt.manifest_list_location,
            "gate1_quarantine_snapshot_id": g1_receipt.snapshot_id if g1_receipt else 0,
        },
    )


@asset(
    name="source_1_ledger_postings_cdc",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 1: Syncs Double-Entry Ledger postings (`postings` + `journal_entries` + `accounts`) into ClickHouse `raw.ledger_postings`.",
)
def source_1_ledger_postings_cdc(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    bootstrap_clickhouse_raw_schema()
    cutoff_date = _resolve_cutoff_date(context)
    where_sql, params, use_append = _resolve_source1_incremental_cutoff(
        "raw.ledger_postings",
        "effective_date",
        "je.effective_date",
        cutoff_date,
    )
    sql_text = f"""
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
        {where_sql}
    """
    client = LedgerClient(db_url=get_postgres_credentials())
    first_chunk, rest_chunks = _iter_postgres_chunks(client, sql_text, params)

    def _stream_posting_rows() -> Iterator[dict[str, Any]]:
        if not first_chunk:
            return
        for chunk in itertools.chain([first_chunk], rest_chunks):
            yield from chunk

    receipt = commit_rows_to_iceberg("bronze", "ledger_postings", _stream_posting_rows(), append=use_append)
    if not (use_append and receipt.row_count == 0):
        sync_iceberg_to_clickhouse_raw(
            "bronze",
            "ledger_postings",
            "raw.ledger_postings",
            receipt=receipt,
            append=use_append,
        )
    context.log.info(
        "Synced %d rows to Iceberg bronze.ledger_postings (snapshot_id=%d, files=%d) and reloaded raw.ledger_postings",
        receipt.row_count,
        receipt.snapshot_id,
        len(receipt.data_files),
    )
    return Output(
        value={"rows_synced": receipt.row_count, "iceberg_snapshot_id": receipt.snapshot_id},
        metadata={
            "rows_synced": receipt.row_count,
            "total_records": receipt.row_count,
            "parquet_file_count": len(receipt.data_files),
            "table": "raw.ledger_postings",
            "iceberg_table": "bronze.ledger_postings",
            "iceberg_snapshot_id": receipt.snapshot_id,
            "manifest_uri": receipt.manifest_list_location,
            "iceberg_manifest": receipt.manifest_list_location,
        },
    )


@asset(
    name="source_2_master_api_sync",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 2: Syncs SCD2 Master Products, Partners, Partner Contracts, and Biller Topup Confirmations into ClickHouse `raw.master_*`.",
)
def source_2_master_api_sync(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    bootstrap_clickhouse_raw_schema()
    db_url = get_postgres_credentials()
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

    cutoff_date = _resolve_cutoff_date(context)
    conf_where = "WHERE settlement_date <= :cutoff_date" if cutoff_date else ""
    conf_params = {"cutoff_date": cutoff_date} if cutoff_date else {}
    client = LedgerClient(db_url=db_url)
    with client.engine.connect() as conn:
        conf_rows = [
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
                    {conf_where}
                    ORDER BY settlement_date, confirmation_id
                    """
                ),
                conf_params,
            ).mappings().all()
        ]

    # Zone 1: Commit SCD2 Master & Topup Confirmations to Apache Iceberg then Sync to ClickHouse raw
    r_prod = commit_rows_to_iceberg("bronze", "master_products", products, append=False)
    r_part = commit_rows_to_iceberg("bronze", "master_partners", partners, append=False)
    r_cont = commit_rows_to_iceberg("bronze", "master_partner_contracts", contracts, append=False)
    r_conf = commit_rows_to_iceberg("bronze", "master_biller_topup_confirmations", conf_rows, append=False)

    sync_iceberg_to_clickhouse_raw("bronze", "master_products", "raw.master_products", receipt=r_prod, append=False)
    sync_iceberg_to_clickhouse_raw("bronze", "master_partners", "raw.master_partners", receipt=r_part, append=False)
    sync_iceberg_to_clickhouse_raw("bronze", "master_partner_contracts", "raw.master_partner_contracts", receipt=r_cont, append=False)
    sync_iceberg_to_clickhouse_raw("bronze", "master_biller_topup_confirmations", "raw.master_biller_topup_confirmations", receipt=r_conf, append=False)

    summary = {
        "master_products": len(products),
        "master_partners": len(partners),
        "master_partner_contracts": len(contracts),
        "master_biller_topup_confirmations": len(conf_rows),
    }
    total_records = sum(summary.values())
    total_files = len(r_prod.data_files) + len(r_part.data_files) + len(r_cont.data_files) + len(r_conf.data_files)
    context.log.info("Synced Source 2 SCD2 Master tables via Iceberg bronze snapshots: %s", summary)
    return Output(
        value=summary,
        metadata={
            **summary,
            "total_records": total_records,
            "parquet_file_count": total_files,
            "iceberg_snapshot_id": r_prod.snapshot_id,
            "manifest_uri": r_prod.manifest_list_location,
            "iceberg_snapshot_master_products": r_prod.snapshot_id,
            "iceberg_snapshot_master_partners": r_part.snapshot_id,
            "iceberg_snapshot_master_partner_contracts": r_cont.snapshot_id,
            "iceberg_snapshot_master_biller_topup_confirmations": r_conf.snapshot_id,
        },
    )


@asset(
    name="source_3_coretelco_biller_sftp",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 3: Ingests CoreTelco Carrier SFTP semicolon-delimited settlement CSVs via data contract & manifest.",
)
def source_3_coretelco_biller_sftp(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    return _ingest_csv_drop_specs(
        context,
        specs=[
            _CsvDropSourceSpec(
                source_name="source_3_biller_coretelco",
                directory=REPO_ROOT / "data" / "drops" / "biller",
                glob_patterns=("coretelco_settlement_*.csv",),
                parser_fn=parse_biller_settlement_csv_drop,
                allow_restatement=True,
                stream_contract="biller_coretelco",
            )
        ],
        iceberg_table="biller_settlement",
        ch_table="raw.biller_settlement",
    )


@asset(
    name="source_4_bank_mutations_bnv_fcsb",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 4: Parses BNV (Indonesian format) and FCSB (English MCM format) bank CSV statements via data contract & manifest.",
)
def source_4_bank_mutations_bnv_fcsb(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    return _ingest_csv_drop_specs(
        context,
        specs=[
            _CsvDropSourceSpec(
                source_name="source_4_bank_bnv",
                directory=REPO_ROOT / "data" / "drops" / "bank" / "bnv",
                glob_patterns=("bnv_*.csv", "bnv_statement_*.csv"),
                parser_fn=parse_bnv_bank_csv_drop,
                allow_restatement=False,
            ),
            _CsvDropSourceSpec(
                source_name="source_4_bank_fcsb",
                directory=REPO_ROOT / "data" / "drops" / "bank" / "fcsb",
                glob_patterns=("fcsb_*.csv", "fcsb_mcm_*.csv"),
                parser_fn=parse_fcsb_bank_csv_drop,
                allow_restatement=False,
            ),
        ],
        iceberg_table="bank_mutations",
        ch_table="raw.bank_mutations",
    )


@asset(
    name="source_5_voucherhub_csv",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Source 5: Ingests VoucherHub secondary reseller CSV drops via data contract & manifest.",
)
def source_5_voucherhub_csv(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    return _ingest_csv_drop_specs(
        context,
        specs=[
            _CsvDropSourceSpec(
                source_name="source_5_voucherhub",
                directory=REPO_ROOT / "data" / "drops" / "voucherhub",
                glob_patterns=("Report_Transaksi_VoucherHub_*.csv",),
                parser_fn=parse_voucherhub_csv_drop,
                allow_restatement=True,
                stream_contract="voucherhub",
            )
        ],
        iceberg_table="voucherhub_transactions",
        ch_table="raw.voucherhub_transactions",
        default_record_revision=True,
    )


@asset(
    name="telcopay_bronze_lookups",
    group_name="1_ingestion",
    retry_policy=RetryPolicy(max_retries=2, delay=15),
    description="Exports conformed Parquet lookups (`catalog_products.parquet`, `partner_tiers.parquet`) to MinIO (`telcopay-data-lake-raw`) and syncs `raw.catalog_products` & `raw.partner_tiers`.",
)
def telcopay_bronze_lookups(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    bootstrap_clickhouse_raw_schema()
    db_url = get_postgres_credentials()
    export_res = export_lookups_to_minio(db_url=db_url)

    products = fetch_master_products(db_url=db_url, include_history=False)
    catalog_lookup_rows = [
        {
            "product_code": p["sku_code"],
            "product_name": p["product_name"],
            "product_type": p["category"],
            "denom_idr": Decimal(str(p["denom_idr"])).quantize(Decimal("0.01")),
            "hpp_biller": Decimal(str(p["hpp_biller"])).quantize(Decimal("0.01")),
            "harga_jual": Decimal(str(p["harga_jual"])).quantize(Decimal("0.01")),
            "biller_code": p["biller_code"],
            "_dlt_load_id": "dagster_bronze_lookup",
            "_dlt_id": f"cat-{p['sku_code']}",
        }
        for p in products
    ]

    partners = fetch_master_partners(db_url=db_url)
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
            "_dlt_load_id": "dagster_bronze_lookup",
            "_dlt_id": f"ptr-{pt['partner_code']}",
        }
        for pt in partners
    ]

    r_cat = commit_rows_to_iceberg("bronze", "catalog_products", catalog_lookup_rows, append=False)
    r_tier = commit_rows_to_iceberg("bronze", "partner_tiers", partner_lookup_rows, append=False)

    sync_iceberg_to_clickhouse_raw("bronze", "catalog_products", "raw.catalog_products", receipt=r_cat, append=False)
    sync_iceberg_to_clickhouse_raw("bronze", "partner_tiers", "raw.partner_tiers", receipt=r_tier, append=False)

    context.log.info("Exported MinIO Parquet lookups and reloaded Iceberg bronze tables: %s", export_res)
    return Output(
        value=export_res,
        metadata={
            "bucket": export_res.get("bucket", "telcopay-data-lake-raw"),
            "products": len(catalog_lookup_rows),
            "partners": len(partner_lookup_rows),
            "total_records": len(catalog_lookup_rows) + len(partner_lookup_rows),
            "parquet_file_count": len(r_cat.data_files) + len(r_tier.data_files),
            "iceberg_snapshot_id": r_cat.snapshot_id,
            "manifest_uri": r_cat.manifest_list_location,
            "iceberg_snapshot_catalog_products": r_cat.snapshot_id,
            "iceberg_snapshot_partner_tiers": r_tier.snapshot_id,
        },
    )


ZONE_1_INGESTION_ASSETS = [
    ods_live_transactions,
    source_1_telcopay_oltp_cdc,
    source_1_ledger_postings_cdc,
    source_2_master_api_sync,
    source_3_coretelco_biller_sftp,
    source_4_bank_mutations_bnv_fcsb,
    source_5_voucherhub_csv,
    telcopay_bronze_lookups,
]

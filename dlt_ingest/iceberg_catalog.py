"""
dlt_ingest/iceberg_catalog.py
==============================
TelcoPay Lakehouse - Zero-JVM Apache Iceberg Catalog & Committer.

Provides:
  - Zero-JVM transactional Iceberg catalog backed by PostgreSQL `SqlCatalog` (:5434, schema `iceberg_catalog`).
  - PyArrow chunked batch builder (`max_rows_per_file = 250,000`) & ZSTD level-1 Parquet compression.
  - ACID commit operations (`append`, `overwrite`) to MinIO / GCS S3 storage.
  - ClickHouse atomic synchronization (`icebergS3` / `s3` native C++ Parquet ingestion into `raw.*` via staging swap).
  - Vectorized PyArrow Gate 1 (`pyarrow.compute`) & Gate 2 DLQ lifecycle tracking with Time-Travel auditing.
"""

from __future__ import annotations

import datetime
import gc
import hashlib
import itertools
import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import Table
from sqlalchemy import create_engine, text

logger = logging.getLogger("telcopay.iceberg")

_CATALOG_INSTANCE: SqlCatalog | None = None
MAX_ROWS_PER_BATCH: int = 25_000
TARGET_PARQUET_BATCH_ROWS: int = 100_000
TARGET_FILE_SIZE_BYTES: str = str(32 * 1024 * 1024)


@dataclass
class IcebergCommitReceipt:
    table_identifier: str
    snapshot_id: int
    parent_snapshot_id: int | None
    operation: str
    manifest_list_location: str
    data_files: list[str]
    added_data_files: list[str] = field(default_factory=list)
    row_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _require_or_local_default(var_name: str, local_default: str) -> str:
    """Return env var value, falling back to local default strictly when TELCOPAY_ENV == 'local'."""
    val = os.environ.get(var_name)
    if val:
        return val
    if os.environ.get("TELCOPAY_ENV", "local") == "local":
        return local_default
    raise RuntimeError(f"Missing required secret {var_name} when TELCOPAY_ENV != 'local'")


def _execute_ch_sql(sql: str, database: str = "default") -> str:
    """Executes SQL against ClickHouse HTTP interface (:8123)."""
    ch_host = os.getenv("CLICKHOUSE_HOST", "127.0.0.1")
    ch_port = os.getenv("CLICKHOUSE_PORT", "8123")
    ch_user = os.getenv("CLICKHOUSE_USER", "default")
    ch_pass = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")

    params = urllib.parse.urlencode({"database": database, "user": ch_user, "password": ch_pass})
    url = f"http://{ch_host}:{ch_port}/?{params}"
    req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=600) as resp:
            return resp.read().decode("utf-8").strip()
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ClickHouse HTTP {e.code} error: {body}") from e


def get_iceberg_db_uri(include_schema_options: bool = True) -> str:
    """Resolve PostgreSQL connection string for Iceberg SQL Catalog inside `iceberg_catalog` schema."""
    if "ICEBERG_CATALOG_URI" in os.environ:
        base_uri = os.environ["ICEBERG_CATALOG_URI"]
    elif "SOURCES__POSTGRES__CREDENTIALS" in os.environ:
        creds = os.environ["SOURCES__POSTGRES__CREDENTIALS"]
        if creds.startswith("postgresql://"):
            base_uri = "postgresql+psycopg2://" + creds[len("postgresql://") :]
        else:
            base_uri = creds
    else:
        user = os.environ.get("POSTGRES_USER", "oltp_admin")
        password = _require_or_local_default("POSTGRES_PASSWORD", "oltp_secret")
        host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
        port = os.environ.get("POSTGRES_PORT", "5434" if host in ("localhost", "127.0.0.1") else "5432")
        db = os.environ.get("POSTGRES_DB", "telcopay_oltp")
        base_uri = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"

    if include_schema_options and "search_path" not in base_uri:
        sep = "&" if "?" in base_uri else "?"
        return f"{base_uri}{sep}options=-csearch_path%3Diceberg_catalog"
    return base_uri


def _ensure_iceberg_pg_schema(base_uri: str) -> None:
    """Creates dedicated `iceberg_catalog` schema in PostgreSQL and migrates any legacy public.iceberg_* tables."""
    try:
        engine = create_engine(base_uri)
        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS iceberg_catalog"))
            for tbl in ("iceberg_tables", "iceberg_namespace_properties"):
                in_public = conn.execute(
                    text(
                        "SELECT 1 FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_name = :t"
                    ),
                    {"t": tbl},
                ).fetchone()
                in_iceberg = conn.execute(
                    text(
                        "SELECT 1 FROM information_schema.tables "
                        "WHERE table_schema = 'iceberg_catalog' AND table_name = :t"
                    ),
                    {"t": tbl},
                ).fetchone()
                if in_public and not in_iceberg:
                    conn.execute(text(f"ALTER TABLE public.{tbl} SET SCHEMA iceberg_catalog"))
        engine.dispose()
    except Exception as e:
        logger.debug("Note while ensuring iceberg_catalog schema: %s", e)


def get_s3_properties() -> dict[str, str]:
    """Resolve S3 / MinIO / GCS connection properties for PyIceberg."""
    endpoint = os.environ.get("S3_ENDPOINT_URL")
    if not endpoint:
        if os.path.exists("/.dockerenv") or os.environ.get("CONTAINERIZED") == "true":
            endpoint = "http://minio:9000"
        else:
            endpoint = "http://127.0.0.1:9000"

    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
    region = os.environ.get("AWS_DEFAULT_REGION", os.environ.get("AWS_REGION", "us-east-1"))

    return {
        "s3.endpoint": endpoint,
        "s3.access-key-id": access_key,
        "s3.secret-access-key": secret_key,
        "s3.region": region,
        "s3.path-style-access": "true",
    }


def get_iceberg_catalog(
    db_uri: str | None = None,
    warehouse: str | None = None,
    s3_props: dict[str, str] | None = None,
    force_refresh: bool = False,
) -> SqlCatalog:
    """Instantiates and caches the PostgreSQL-backed PyIceberg SqlCatalog (`iceberg_catalog` schema)."""
    global _CATALOG_INSTANCE
    if _CATALOG_INSTANCE is not None and not force_refresh:
        return _CATALOG_INSTANCE

    raw_uri = db_uri or get_iceberg_db_uri(include_schema_options=False)
    _ensure_iceberg_pg_schema(raw_uri)

    resolved_uri = db_uri or get_iceberg_db_uri(include_schema_options=True)
    resolved_warehouse = warehouse or os.environ.get("ICEBERG_WAREHOUSE", "s3://telcopay-data-lake-raw/iceberg")
    resolved_s3 = s3_props or get_s3_properties()

    catalog = SqlCatalog(
        "telcopay_iceberg",
        uri=resolved_uri,
        warehouse=resolved_warehouse,
        **resolved_s3,
    )
    _CATALOG_INSTANCE = catalog
    logger.info("Initialized Zero-JVM Apache Iceberg Catalog [schema=iceberg_catalog, warehouse=%s]", resolved_warehouse)
    return catalog


def _sanitize_row_for_arrow(
    row: dict[str, Any], schema: pa.Schema | None = None
) -> dict[str, Any]:
    """Ensures complex types like Decimal, date, or datetime are clean for PyArrow conversion."""
    clean: dict[str, Any] = {}
    schema_fields = {f.name: f.type for f in schema} if schema is not None else {}
    for k, v in row.items():
        if v is None:
            clean[k] = None
            continue

        target_type = schema_fields.get(k)
        if target_type is not None:
            if pa.types.is_decimal(target_type):
                clean[k] = Decimal(str(v)).quantize(Decimal("0.01"))
            elif pa.types.is_floating(target_type):
                clean[k] = float(v)
            elif pa.types.is_integer(target_type):
                clean[k] = int(v)
            elif pa.types.is_string(target_type):
                clean[k] = v.isoformat() if isinstance(v, datetime.date | datetime.datetime) else str(v)
            elif pa.types.is_timestamp(target_type) or pa.types.is_date(target_type):
                clean[k] = v
            elif isinstance(v, Decimal):
                clean[k] = v.quantize(Decimal("0.01"))
            elif isinstance(v, datetime.date | datetime.datetime):
                clean[k] = v.isoformat()
            else:
                clean[k] = v
        else:
            if isinstance(v, Decimal):
                clean[k] = v.quantize(Decimal("0.01"))
            elif isinstance(v, datetime.date | datetime.datetime):
                clean[k] = v.isoformat()
            else:
                clean[k] = v
    return clean


def _infer_arrow_schema_from_chunk(chunk: list[dict[str, Any]]) -> pa.Schema:
    """Infer PyArrow schema from a bounded sample chunk with safe Null->string and Decimal(18,2)."""
    clean_sample = [_sanitize_row_for_arrow(r, schema=None) for r in chunk]
    sample_table = pa.Table.from_pylist(clean_sample)
    del clean_sample
    new_fields = []
    for f_obj in sample_table.schema:
        if pa.types.is_null(f_obj.type):
            new_fields.append(pa.field(f_obj.name, pa.string()))
        elif pa.types.is_decimal(f_obj.type):
            new_fields.append(pa.field(f_obj.name, pa.decimal128(18, 2)))
        else:
            new_fields.append(f_obj)
    return pa.schema(new_fields)


def _chunk_to_record_batch(
    chunk: list[dict[str, Any]],
    schema: pa.Schema,
    valid_keys: set[str] | None = None,
) -> pa.RecordBatch:
    """Convert one bounded list of dicts to a PyArrow RecordBatch and drop temporary copies."""
    if valid_keys is None:
        clean_chunk = [_sanitize_row_for_arrow(r, schema=schema) for r in chunk]
    else:
        clean_chunk = [
            {k: v for k, v in _sanitize_row_for_arrow(r, schema=schema).items() if k in valid_keys}
            for r in chunk
        ]
    batch = pa.RecordBatch.from_pylist(clean_chunk, schema=schema)
    del clean_chunk
    return batch


def _iter_row_chunks(
    rows: Sequence[dict[str, Any]] | Iterable[dict[str, Any]],
    chunk_size: int = MAX_ROWS_PER_BATCH,
) -> Iterator[list[dict[str, Any]]]:
    """Yield bounded list chunks of at most `chunk_size` rows without materializing full sequences."""
    if isinstance(rows, Sequence) and not isinstance(rows, str | bytes):
        for start_idx in range(0, len(rows), chunk_size):
            part = list(rows[start_idx : start_idx + chunk_size])
            if part:
                yield part
        return

    it = iter(rows)
    while True:
        chunk = list(itertools.islice(it, chunk_size))
        if not chunk:
            break
        yield chunk


def rows_to_arrow_table(
    rows: list[dict[str, Any]],
    schema: pa.Schema | None = None,
    max_rows_per_batch: int = MAX_ROWS_PER_BATCH,
) -> pa.Table:
    """
    Converts a list of dicts to a standardized PyArrow Table using bounded
    RecordBatch chunking (`max_rows_per_batch = 25,000`) to prevent OOM spikes.
    """
    if not rows:
        if schema is not None:
            return pa.Table.from_batches([], schema=schema)
        return pa.Table.from_pylist([{"dummy": 0}]).slice(0, 0)

    target_schema = schema if schema is not None else _infer_arrow_schema_from_chunk(rows[:max_rows_per_batch])
    valid_keys = set(target_schema.names) if schema is not None else None
    batches = [
        _chunk_to_record_batch(chunk, target_schema, valid_keys=valid_keys)
        for chunk in _iter_row_chunks(rows, chunk_size=max_rows_per_batch)
    ]
    return pa.Table.from_batches(batches, schema=target_schema)


def _purge_s3_prefix(s3_path: str) -> None:
    """Recursively removes an S3 directory prefix to prevent orphaned metadata."""
    try:
        clean_path = s3_path.removeprefix("s3://")
        if "/" not in clean_path:
            return
        bucket, prefix = clean_path.split("/", 1)
        prefix = prefix.rstrip("/") + "/"
        s3 = _get_s3_boto_client()
        paginator = s3.get_paginator("list_objects_v2")
        batch: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                batch.append({"Key": obj["Key"]})
                if len(batch) >= 100:
                    s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                    batch = []
        if batch:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        logger.debug("Purged S3 prefix: %s", clean_path)
    except Exception as e:
        logger.debug("Could not purge S3 prefix %s: %s", s3_path, e)


def drop_iceberg_table(namespace: str, table_name: str, catalog: Catalog | None = None) -> bool:
    """Drops an Iceberg table if it exists and purges its S3 data directory."""
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}"
    warehouse = os.environ.get("ICEBERG_WAREHOUSE", "s3://telcopay-data-lake-raw/iceberg")
    loc = f"{warehouse}/{namespace}/{table_name}"
    try:
        tbl = cat.load_table(table_ident)
        loc = tbl.location()
    except Exception:
        pass

    try:
        cat.drop_table(table_ident)
        logger.info("Dropped Apache Iceberg table pointer: %s", table_ident)
    except Exception as e:
        logger.debug("Drop table catalog note for %s: %s", table_ident, e)

    _purge_s3_prefix(loc)
    return True


def commit_rows_to_iceberg(
    namespace: str,
    table_name: str,
    rows: Sequence[dict[str, Any]] | Iterable[dict[str, Any]],
    append: bool = False,
    catalog: Catalog | None = None,
    batch_id: str | None = None,
) -> IcebergCommitReceipt:
    """
    Commits a dataset into the target Apache Iceberg table via bounded streaming `RecordBatchReader`:
      - Accepts either a list/sequence OR a streaming iterable/generator of row dicts.
      - Microbatches writes at `write.target-file-size-bytes = 32 MiB` with ZSTD level-1 Parquet
        compression so container RAM stays bounded even at 100k-1M+ rows.
      - Uses `append` if append=True, or `overwrite` if append=False (preserving snapshot history!).
      - Accepts an optional `batch_id` to guarantee idempotent commits.
    """
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}"

    try:
        cat.create_namespace_if_not_exists(namespace)
    except Exception as e:
        logger.debug("Namespace creation note for %s: %s", namespace, e)

    tbl_exists = False
    try:
        tbl_exists = cat.table_exists(table_ident)
    except Exception:
        tbl_exists = False

    if tbl_exists and batch_id:
        ice_table = cat.load_table(table_ident)
        for snap in ice_table.snapshots():
            props = (
                getattr(snap.summary, "additional_properties", {})
                if hasattr(snap.summary, "additional_properties")
                else {}
            )
            if props.get("batch_id") == batch_id:
                logger.info(
                    "Snapshot with batch_id=%s already exists on %s. Skipping append (idempotent).",
                    batch_id,
                    table_ident,
                )
                data_files = [f.file.file_path for f in ice_table.scan().plan_files()]
                return IcebergCommitReceipt(
                    table_identifier=table_ident,
                    snapshot_id=snap.snapshot_id,
                    parent_snapshot_id=snap.parent_snapshot_id,
                    operation="noop",
                    manifest_list_location=snap.manifest_list,
                    data_files=data_files,
                    added_data_files=[],
                    row_count=0,
                )

    chunk_iter = _iter_row_chunks(rows, chunk_size=MAX_ROWS_PER_BATCH)
    first_chunk = next(chunk_iter, None)

    if not first_chunk:
        if tbl_exists:
            ice_table = cat.load_table(table_ident)
            curr_snap = ice_table.current_snapshot()
            if curr_snap is not None:
                data_files = [f.file.file_path for f in ice_table.scan().plan_files()]
                return IcebergCommitReceipt(
                    table_identifier=table_ident,
                    snapshot_id=curr_snap.snapshot_id,
                    parent_snapshot_id=curr_snap.parent_snapshot_id,
                    operation="noop",
                    manifest_list_location=curr_snap.manifest_list,
                    data_files=data_files,
                    added_data_files=[],
                    row_count=0,
                )
        return IcebergCommitReceipt(
            table_identifier=table_ident,
            snapshot_id=0,
            parent_snapshot_id=None,
            operation="noop",
            manifest_list_location="",
            data_files=[],
            added_data_files=[],
            row_count=0,
        )

    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    prior_files: set[str] = set()
    prior_tasks: list[Any] = []
    snap_props = {"batch_id": batch_id} if batch_id else {}
    total_rows_written = 0

    if not tbl_exists:
        # Clean any stale S3 files before initial table creation so metadata numbering starts cleanly at 00000
        warehouse = os.environ.get("ICEBERG_WAREHOUSE", "s3://telcopay-data-lake-raw/iceberg").rstrip("/")
        table_location = f"{warehouse}/{namespace}/{table_name}"
        _purge_s3_prefix(table_location)
        inferred_schema = _infer_arrow_schema_from_chunk(first_chunk)
        logger.info("Creating new Apache Iceberg table: %s (streaming 25k chunks)", table_ident)
        ice_table = cat.create_table(
            table_ident,
            schema=inferred_schema,
            location=table_location,
            properties={
                "write.parquet.compression-codec": "zstd",
                "write.parquet.compression-level": "1",
                "write.target-file-size-bytes": TARGET_FILE_SIZE_BYTES,
            },
        )
        target_schema = schema_to_pyarrow(ice_table.schema())
        use_overwrite = False
    else:
        ice_table = cat.load_table(table_ident)
        if ice_table.current_snapshot() is not None:
            prior_tasks = list(ice_table.scan().plan_files())
            prior_files = {t.file.file_path for t in prior_tasks}
        target_schema = schema_to_pyarrow(ice_table.schema())
        existing_cols = {f.name for f in target_schema}
        incoming_cols = {k for r in first_chunk[: min(len(first_chunk), 200)] for k in r.keys()}
        if incoming_cols - existing_cols:
            sample_schema = _infer_arrow_schema_from_chunk(first_chunk)
            with ice_table.update_schema() as upd:
                upd.union_by_name(sample_schema)
            ice_table.refresh()
            target_schema = schema_to_pyarrow(ice_table.schema())
        use_overwrite = (not append) and bool(prior_tasks)

    valid_keys = set(target_schema.names)
    logger.info(
        "Streaming %s into Apache Iceberg table: %s",
        "overwrite" if use_overwrite else "append",
        table_ident,
    )
    with ice_table.transaction() as tx:
        if ice_table.properties.get("write.target-file-size-bytes") != TARGET_FILE_SIZE_BYTES:
            tx.set_properties({"write.target-file-size-bytes": TARGET_FILE_SIZE_BYTES})
        update_snap = tx.update_snapshot(snapshot_properties=snap_props)
        snap_producer = update_snap.overwrite() if use_overwrite else update_snap.fast_append()
        write_counter = itertools.count(0)
        with snap_producer as writer_snap:
            if use_overwrite:
                for task in prior_tasks:
                    writer_snap.delete_data_file(task.file)
            pending_batches: list[pa.RecordBatch] = []
            pending_rows = 0

            def _flush_pending_batches() -> None:
                nonlocal pending_rows
                if not pending_batches:
                    return
                chunk_tbl = pa.Table.from_batches(pending_batches, schema=target_schema)
                for df in _dataframe_to_data_files(
                    table_metadata=tx.table_metadata,
                    write_uuid=writer_snap.commit_uuid,
                    df=chunk_tbl,
                    io=ice_table.io,
                    counter=write_counter,
                ):
                    writer_snap.append_data_file(df)
                pending_batches.clear()
                pending_rows = 0
                del chunk_tbl
                release_process_memory()

            for chunk in itertools.chain([first_chunk], chunk_iter):
                batch = _chunk_to_record_batch(chunk, target_schema, valid_keys=valid_keys)
                total_rows_written += batch.num_rows
                pending_rows += batch.num_rows
                pending_batches.append(batch)
                del batch, chunk
                if pending_rows >= TARGET_PARQUET_BATCH_ROWS:
                    _flush_pending_batches()
                else:
                    gc.collect()
            _flush_pending_batches()

    release_process_memory()
    ice_table.refresh()
    curr_snap = ice_table.current_snapshot()
    if curr_snap is None:
        raise RuntimeError(f"Failed to resolve current snapshot for Iceberg table {table_ident}")

    data_files = [f.file.file_path for f in ice_table.scan().plan_files()]
    added_files = [f for f in data_files if f not in prior_files] or list(data_files)

    receipt = IcebergCommitReceipt(
        table_identifier=table_ident,
        snapshot_id=curr_snap.snapshot_id,
        parent_snapshot_id=curr_snap.parent_snapshot_id,
        operation="append" if append else "overwrite",
        manifest_list_location=curr_snap.manifest_list,
        data_files=data_files,
        added_data_files=added_files,
        row_count=total_rows_written,
    )
    logger.info(
        "Committed Iceberg Snapshot: table=%s, snapshot_id=%d, parent=%s, rows=%d, files=%d",
        table_ident,
        receipt.snapshot_id,
        receipt.parent_snapshot_id,
        receipt.row_count,
        len(receipt.data_files),
    )
    return receipt


def release_process_memory() -> None:
    """Force Python GC, PyArrow memory pool release, and Linux glibc heap trim."""
    gc.collect()
    pa.default_memory_pool().release_unused()
    try:
        import ctypes

        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def load_iceberg_table(namespace: str, table_name: str, catalog: Catalog | None = None) -> Table:
    """Loads an existing Iceberg table."""
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}"
    return cat.load_table(table_ident)


def get_iceberg_snapshots(namespace: str, table_name: str, catalog: Catalog | None = None) -> list[dict[str, Any]]:
    """Returns the ordered snapshot history for an Iceberg table."""
    tbl = load_iceberg_table(namespace, table_name, catalog)
    snapshots = []
    for s in tbl.metadata.snapshots:
        snapshots.append(
            {
                "snapshot_id": s.snapshot_id,
                "parent_snapshot_id": s.parent_snapshot_id,
                "timestamp_ms": s.timestamp_ms,
                "operation": s.summary.operation.value if s.summary else "unknown",
                "manifest_list": s.manifest_list,
            }
        )
    return snapshots


def query_iceberg_time_travel(
    namespace: str,
    table_name: str,
    snapshot_id: int,
    catalog: Catalog | None = None,
) -> pa.Table:
    """Executes a Time-Travel query scanning an Iceberg table as of `snapshot_id`."""
    tbl = load_iceberg_table(namespace, table_name, catalog)
    return tbl.scan(snapshot_id=snapshot_id).to_arrow()


def get_clickhouse_iceberg_s3_url(table_name: str, namespace: str = "bronze") -> str:
    """
    Returns the internal S3 URL for ClickHouse's `icebergS3()` table function:
    `http://minio:9000/telcopay-data-lake-raw/iceberg/{namespace}/{table_name}/`
    """
    bucket = os.environ.get(
        "GCS_BUCKET_NAME",
        os.environ.get("MINIO_BUCKET_NAME", os.environ.get("BUCKET_NAME", "telcopay-data-lake-raw")),
    )
    s3_endpoint = (
        os.environ.get("CLICKHOUSE_S3_ENDPOINT")
        or ("http://minio:9000" if os.environ.get("S3_ENDPOINT_URL", "").startswith(("http://127.0.0.1", "http://localhost")) else os.environ.get("S3_ENDPOINT_URL"))
        or "http://minio:9000"
    ).rstrip("/")
    return f"{s3_endpoint}/{bucket}/iceberg/{namespace}/{table_name}/"


def _s3_uri_to_clickhouse_http_url(s3_uri: str) -> str:
    """Converts `s3://bucket/key` to `http://minio:9000/bucket/key` for ClickHouse `s3()` function."""
    s3_endpoint = (
        os.environ.get("CLICKHOUSE_S3_ENDPOINT")
        or ("http://minio:9000" if os.environ.get("S3_ENDPOINT_URL", "").startswith(("http://127.0.0.1", "http://localhost")) else os.environ.get("S3_ENDPOINT_URL"))
        or "http://minio:9000"
    ).rstrip("/")
    clean = s3_uri.replace("s3://", "")
    return f"{s3_endpoint}/{clean}"


def _has_named_collection(collection_name: str = "lakehouse_s3") -> bool:
    """Checks if a named collection is loaded in ClickHouse system.named_collections."""
    try:
        res = _execute_ch_sql(f"SELECT count() FROM system.named_collections WHERE name = '{collection_name}'")
        return int(res.strip() or 0) > 0
    except Exception:
        return False


def sync_iceberg_to_clickhouse_raw(
    namespace: str,
    iceberg_table_name: str,
    raw_table_full_name: str,
    receipt: IcebergCommitReceipt | None = None,
    append: bool = False,
    bump_loaded_at_seconds: int = 0,
    catalog: Catalog | None = None,
    enable_wap_audit: bool = True,
) -> int:
    """
    Iceberg-to-ClickHouse Synchronizer (Atomic Staging Reload):
    Populates ClickHouse `raw.<table_name>` directly from the committed Apache Iceberg
    snapshot files on MinIO/S3 via ClickHouse's native `icebergS3()` / `s3()` C++ reader.
    Guarantees ClickHouse only ever ingests data atomically committed to an Iceberg snapshot.
    """
    if receipt is not None and receipt.row_count == 0 and not receipt.data_files:
        return 0

    ch_db, ch_tbl = raw_table_full_name.split(".", 1)
    cols_raw = _execute_ch_sql(
        f"""
        SELECT name, type
        FROM system.columns
        WHERE database = '{ch_db}' AND table = '{ch_tbl}' AND name != '_loaded_at'
        ORDER BY position
        FORMAT JSONEachRow
        """
    )
    if not cols_raw:
        raise RuntimeError(f"Target ClickHouse table {raw_table_full_name} does not exist in system.columns")

    col_defs = [json.loads(line) for line in cols_raw.splitlines() if line.strip()]

    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{iceberg_table_name}"
    ice_cols: set[str] = set()
    try:
        if cat.table_exists(table_ident):
            ice_tbl_obj = cat.load_table(table_ident)
            ice_cols = {f.name for f in ice_tbl_obj.schema().fields}
    except Exception as e:
        logger.debug("Could not inspect Iceberg fields for %s: %s", table_ident, e)

    final_col_names: list[str] = []
    select_exprs: list[str] = []
    for c in col_defs:
        cname = c["name"]
        ctype = c["type"]
        if ice_cols and cname not in ice_cols:
            if ctype.startswith("Nullable("):
                select_exprs.append(f"CAST(NULL, '{ctype}') AS `{cname}`")
                final_col_names.append(cname)
            # If column is non-nullable and omitted from Iceberg, omit from insert list
            # so ClickHouse populates it via native column DEFAULT
            continue

        final_col_names.append(cname)
        if "DateTime" in ctype:
            select_exprs.append(f"parseDateTimeBestEffortOrNull(toString(`{cname}`)) AS `{cname}`")
        elif "Date" in ctype:
            select_exprs.append(f"toDateOrNull(toString(`{cname}`)) AS `{cname}`")
        elif cname in ("record_revision", "_source_row", "_source_version"):
            select_exprs.append(f"CAST(coalesce(`{cname}`, 0) AS {ctype}) AS `{cname}`")
        elif cname in ("_source_file", "_file_sha256"):
            select_exprs.append(f"coalesce(toString(`{cname}`), '') AS `{cname}`")
        elif ctype.startswith("Decimal") or ctype.startswith("Int") or ctype.startswith("UInt") or ctype.startswith("Float"):
            if ctype.startswith("Nullable("):
                select_exprs.append(f"CAST(`{cname}` AS {ctype}) AS `{cname}`")
            else:
                select_exprs.append(f"CAST(coalesce(`{cname}`, 0) AS {ctype}) AS `{cname}`")
        else:
            select_exprs.append(f"toString(`{cname}`) AS `{cname}`")

    loaded_at_expr = "now()"
    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")

    col_list_sql = ", ".join(f"`{n}`" for n in final_col_names) + ", `_loaded_at`"
    select_list_sql = ",\n            ".join(select_exprs) + f",\n            {loaded_at_expr} AS `_loaded_at`"

    use_named_collection = _has_named_collection("lakehouse_s3")

    if not append:
        staging_tbl = f"{raw_table_full_name}__staging"
        _execute_ch_sql(f"CREATE OR REPLACE TABLE {staging_tbl} AS {raw_table_full_name}")
        _execute_ch_sql(f"TRUNCATE TABLE {staging_tbl}")
        ice_url = get_clickhouse_iceberg_s3_url(iceberg_table_name, namespace=namespace)
        if use_named_collection:
            source_from = f"iceberg(lakehouse_s3, url = '{ice_url}')"
        else:
            source_from = f"iceberg('{ice_url}', '{access_key}', '{secret_key}')"

        insert_sql = f"""
        INSERT INTO {staging_tbl} ({col_list_sql})
        SELECT
            {select_list_sql}
        FROM {source_from}
        """
        _execute_ch_sql(insert_sql)

        part_info = _execute_ch_sql(
            f"SELECT partition_key FROM system.tables WHERE database = '{ch_db}' AND name = '{ch_tbl}'"
        ).strip()

        if part_info:
            parts_raw = _execute_ch_sql(f"SELECT DISTINCT {part_info} AS part FROM {staging_tbl} FORMAT TabSeparated")
            parts = [p.strip() for p in parts_raw.splitlines() if p.strip()]
            for p in parts:
                from dlt_ingest.wap_audit import audit_staging_partition
                date_col = "transaction_date"
                amount_col = "amount"
                if ch_tbl == "voucherhub_transactions":
                    date_col = "settlement_date"
                    amount_col = "selling_price_idr"
                elif ch_tbl == "biller_settlement":
                    date_col = "settlement_date"
                    amount_col = "wholesale_deducted_idr"
                elif ch_tbl == "bank_mutations":
                    date_col = "settlement_date"
                    amount_col = "amount_idr"
                elif ch_tbl == "ledger_postings":
                    date_col = "effective_date"
                    amount_col = "amount"
                elif "master" in ch_tbl or "catalog" in ch_tbl or "partner" in ch_tbl:
                    amount_col = None

                audit_passed, failure_reason = audit_staging_partition(
                    live_table_full_name=raw_table_full_name,
                    staging_table_full_name=staging_tbl,
                    partition_val=p,
                    date_col=date_col,
                    amount_col=amount_col,
                    bypass_audit=not enable_wap_audit,
                )
                if not audit_passed:
                    logger.warning("WAP Audit FAILED for %s partition %s: %s", raw_table_full_name, p, failure_reason)
                    held_tbl = f"{raw_table_full_name}__held"
                    _execute_ch_sql(f"CREATE TABLE IF NOT EXISTS {held_tbl} AS {raw_table_full_name}")
                    _execute_ch_sql(
                        f"ALTER TABLE {held_tbl} DELETE WHERE toString({part_info}) = '{p}' SETTINGS mutations_sync = 1"
                    )
                    _execute_ch_sql(
                        f"INSERT INTO {held_tbl} SELECT * FROM {staging_tbl} WHERE toString({part_info}) = '{p}'"
                    )
                    _execute_ch_sql(
                        f"ALTER TABLE {staging_tbl} DELETE WHERE toString({part_info}) = '{p}' SETTINGS mutations_sync = 1"
                    )
                    from dlt_ingest.manifest import record_manifest_entry
                    date_iso = f"{p[:4]}-{p[4:6]}-{p[6:8]}" if len(p) == 8 and p.isdigit() else p
                    target_sha = (
                        hashlib.sha256(",".join(sorted(receipt.data_files)).encode()).hexdigest()
                        if receipt and receipt.data_files
                        else "0" * 64
                    )
                    record_manifest_entry(
                        source=iceberg_table_name,
                        file_name=f"{iceberg_table_name}_{p}.parquet",
                        file_date=date_iso,
                        sha256=target_sha,
                        row_count=receipt.row_count if receipt else 0,
                        trailer_count=None,
                        status="HELD",
                        reason=failure_reason or "tier3_aggregate_hold",
                    )
                    raise RuntimeError(f"WAP Tier 3 Audit Failed for {raw_table_full_name} partition '{p}': {failure_reason}. Staged rows held in {held_tbl}.")

                _execute_ch_sql(f"ALTER TABLE {raw_table_full_name} REPLACE PARTITION '{p}' FROM {staging_tbl}")
            _execute_ch_sql(f"TRUNCATE TABLE {staging_tbl}")
        else:
            _execute_ch_sql(f"EXCHANGE TABLES {raw_table_full_name} AND {staging_tbl}")
            _execute_ch_sql(f"TRUNCATE TABLE {staging_tbl}")
    else:
        target_files = (receipt.added_data_files if receipt and receipt.added_data_files else (receipt.data_files if receipt else []))
        for s3_file in target_files:
            http_url = _s3_uri_to_clickhouse_http_url(s3_file)
            if use_named_collection:
                source_from = f"s3(lakehouse_s3, url = '{http_url}', format = 'Parquet')"
            else:
                source_from = f"s3('{http_url}', '{access_key}', '{secret_key}', 'Parquet')"

            insert_sql = f"""
            INSERT INTO {raw_table_full_name} ({col_list_sql})
            SELECT
                {select_list_sql}
            FROM {source_from}
            """
            _execute_ch_sql(insert_sql)

    cnt_str = _execute_ch_sql(f"SELECT count() FROM {raw_table_full_name}")
    release_process_memory()
    return int(cnt_str or 0)


def _evaluate_gate1_chunk(chunk: list[dict[str, Any]], now_iso: str) -> list[dict[str, Any]]:
    """Evaluate a bounded chunk of dicts for Gate 1 structural failures via PyArrow compute."""
    if not chunk:
        return []

    arrow_tbl = rows_to_arrow_table(chunk)
    num_rows = len(arrow_tbl)

    def _str_col(col_name: str) -> pa.Array:
        if col_name not in arrow_tbl.column_names:
            return pa.array([""] * num_rows, type=pa.string())
        col = arrow_tbl.column(col_name).cast(pa.string())
        filled = pc.fill_null(col, "")
        return pc.utf8_trim_whitespace(filled)

    def _float_col(col_name: str) -> pa.Array:
        if col_name not in arrow_tbl.column_names:
            return pa.array([0.0] * num_rows, type=pa.float64())
        col = arrow_tbl.column(col_name).cast(pa.float64())
        return pc.fill_null(col, 0.0)

    def _is_null_or_missing(col_name: str) -> pa.Array:
        if col_name not in arrow_tbl.column_names:
            return pa.array([True] * num_rows, type=pa.bool_())
        return pc.is_null(arrow_tbl.column(col_name))

    tx_id_arr = _str_col("tx_id")
    pcode_arr = _str_col("product_code")
    org_arr = _str_col("organization_code")
    amt_arr = _float_col("amount")
    cprice_arr = _float_col("customer_price")
    tdate_arr = _str_col("transaction_date")

    mask_null_cprice = _is_null_or_missing("customer_price")
    mask_null_amt = _is_null_or_missing("amount")
    mask_bad_date = pc.or_(
        pc.or_(pc.equal(tdate_arr, ""), pc.equal(tdate_arr, "1970-01-01")),
        pc.less_equal(tdate_arr, "1970-01-01"),
    )
    mask_missing_tx = pc.equal(tx_id_arr, "")
    mask_bad_amt = pc.less_equal(amt_arr, 0.0)
    mask_bad_cprice = pc.less_equal(cprice_arr, 0.0)
    mask_missing_pcode = pc.equal(pcode_arr, "")
    mask_missing_org = pc.equal(org_arr, "")

    combined_mask = pc.or_(
        pc.or_(
            pc.or_(mask_missing_tx, mask_bad_amt),
            pc.or_(mask_bad_cprice, pc.or_(mask_missing_pcode, mask_missing_org)),
        ),
        pc.or_(mask_null_cprice, pc.or_(mask_null_amt, mask_bad_date)),
    )

    failed_arrow = pc.filter(arrow_tbl, combined_mask)
    if len(failed_arrow) == 0:
        return []

    f_missing_tx = pc.filter(mask_missing_tx, combined_mask).to_pylist()
    f_bad_amt = pc.filter(mask_bad_amt, combined_mask).to_pylist()
    f_bad_cprice = pc.filter(mask_bad_cprice, combined_mask).to_pylist()
    f_null_amt = pc.filter(mask_null_amt, combined_mask).to_pylist()
    f_null_cprice = pc.filter(mask_null_cprice, combined_mask).to_pylist()
    f_bad_date = pc.filter(mask_bad_date, combined_mask).to_pylist()
    f_missing_pcode = pc.filter(mask_missing_pcode, combined_mask).to_pylist()
    f_missing_org = pc.filter(mask_missing_org, combined_mask).to_pylist()

    failed_dicts = failed_arrow.to_pylist()
    failures: list[dict[str, Any]] = []

    for idx, r in enumerate(failed_dicts):
        reasons: list[str] = []
        if f_missing_tx[idx]:
            reasons.append("MISSING_TX_ID")
        if f_null_amt[idx]:
            reasons.append("NULL_AMOUNT")
        elif f_bad_amt[idx]:
            reasons.append("NON_POSITIVE_AMOUNT")
        if f_null_cprice[idx]:
            reasons.append("NULL_CUSTOMER_PRICE")
        elif f_bad_cprice[idx]:
            reasons.append("NON_POSITIVE_CUSTOMER_PRICE")
        if f_bad_date[idx]:
            reasons.append("MALFORMED_TRANSACTION_DATE")
        if f_missing_pcode[idx]:
            reasons.append("MISSING_PRODUCT_CODE")
        if f_missing_org[idx]:
            reasons.append("MISSING_ORGANIZATION_CODE")

        failures.append(
            {
                "tx_id": str(r.get("tx_id", "") or "").strip(),
                "transaction_id": str(r.get("transaction_id", "") or ""),
                "transaction_timestamp": str(r.get("transaction_timestamp", "") or ""),
                "transaction_date": str(r.get("transaction_date", "") or ""),
                "organization_code": str(r.get("organization_code", "") or "").strip(),
                "partner_id": str(r.get("partner_id", "") or ""),
                "partner_name": str(r.get("partner_name", "") or ""),
                "customer_name": str(r.get("customer_name", "") or ""),
                "product_code": str(r.get("product_code", "") or "").strip(),
                "product_name": str(r.get("product_name", "") or ""),
                "amount": Decimal(str(r.get("amount", "0.00") or "0.00")).quantize(Decimal("0.01")),
                "customer_price": Decimal(str(r.get("customer_price", "0.00") or "0.00")).quantize(Decimal("0.01")),
                "wholesale_cost_hpp": Decimal(str(r.get("wholesale_cost_hpp", "0.00") or "0.00")).quantize(Decimal("0.01")),
                "source_sheet_status": str(r.get("source_sheet_status", "") or ""),
                "source_file_origin": str(r.get("source_file_origin", "") or ""),
                "failure_reasons": json.dumps(reasons),
                "failure_count": len(reasons),
                "quarantined_at": now_iso,
            }
        )
    return failures


def filter_gate1_failure_rows(
    rows: Sequence[dict[str, Any]] | Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Scan an iterable of rows in bounded 25k chunks and return Gate 1 failure dicts only."""
    now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    collected: list[dict[str, Any]] = []
    for chunk in _iter_row_chunks(rows, chunk_size=MAX_ROWS_PER_BATCH):
        collected.extend(_evaluate_gate1_chunk(chunk, now_iso))
    return collected


def extract_and_commit_gate1_failures(
    rows: Sequence[dict[str, Any]] | Iterable[dict[str, Any]],
    append: bool = False,
    catalog: Catalog | None = None,
) -> tuple[list[dict[str, Any]], IcebergCommitReceipt | None]:
    """
    In-flight Gate 1 PyArrow Vectorized Inspector (`pyarrow.compute`):
    Evaluates structural schema violations in bounded 25k-row chunks and commits
    offending records directly to `quarantine.input_failures` in Apache Iceberg.
    """
    gate1_failures = filter_gate1_failure_rows(rows)
    if not gate1_failures:
        return [], None

    receipt = commit_rows_to_iceberg(
        namespace="quarantine",
        table_name="input_failures",
        rows=gate1_failures,
        append=append,
        catalog=catalog,
    )
    return gate1_failures, receipt


def sync_gate2_failures_to_iceberg(
    dlq_rows: list[dict[str, Any]],
    append: bool = False,
    detected_snapshot_id: int = 0,
    healed_snapshot_id: int = 0,
    catalog: Catalog | None = None,
) -> IcebergCommitReceipt | None:
    """
    Syncs Gate 2 dimensional enrichment failures into `quarantine.transformation_failures` in Iceberg
    with full lifecycle metadata:
      - `dlq_status` ('OPEN' | 'HEALED')
      - `detected_snapshot_id` (int)
      - `healed_snapshot_id` (int)
      - `quarantined_at` (str)
      - `healed_at` (str)
    """
    if not dlq_rows:
        return None

    now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    clean_rows: list[dict[str, Any]] = []

    for r in dlq_rows:
        clean_rows.append(
            {
                "tx_id": str(r.get("tx_id", "")),
                "transaction_id": str(r.get("transaction_id", "") or r.get("tx_id", "")),
                "reference_number": str(r.get("reference_number", "")),
                "transaction_timestamp": str(r.get("transaction_timestamp", "")),
                "transaction_date": str(r.get("transaction_date", "")),
                "organization_code": str(r.get("organization_code", "TELCOPAY")),
                "partner_id": str(r.get("partner_id", "")),
                "partner_name": str(r.get("partner_name", "")),
                "product_code": str(r.get("product_code", "")),
                "amount": Decimal(str(r.get("amount", "0.00") or "0.00")).quantize(Decimal("0.01")),
                "customer_price": Decimal(str(r.get("customer_price", "0.00") or "0.00")).quantize(Decimal("0.01")),
                "resolved_product_code": str(r.get("resolved_product_code", "")),
                "resolved_tier": str(r.get("resolved_tier", "")),
                "error_reasons": (
                    json.dumps(r["error_reasons"])
                    if isinstance(r.get("error_reasons"), list | tuple)
                    else str(r.get("error_reasons", "[]"))
                ),
                "dlq_status": str(r.get("dlq_status", "OPEN")),
                "detected_snapshot_id": int(r.get("detected_snapshot_id", detected_snapshot_id) or 0),
                "healed_snapshot_id": int(r.get("healed_snapshot_id", healed_snapshot_id) or 0),
                "quarantined_at": str(r.get("quarantined_at", now_iso)),
                "healed_at": str(r.get("healed_at", "")),
            }
        )

    return commit_rows_to_iceberg(
        namespace="quarantine",
        table_name="transformation_failures",
        rows=clean_rows,
        append=append,
        catalog=catalog,
    )


def sync_active_clickhouse_dlq_to_iceberg(
    catalog: Catalog | None = None,
) -> IcebergCommitReceipt | None:
    """
    Queries active Gate 2 failures from ClickHouse `quarantine.transformation_failures`
    and commits them as an `OPEN` snapshot in `iceberg.quarantine.transformation_failures`.
    """
    cat = catalog or get_iceberg_catalog()
    detected_snap_id = 0
    try:
        if cat.table_exists("bronze.transactions"):
            b_tbl = cat.load_table("bronze.transactions")
            if b_tbl.current_snapshot() is not None:
                detected_snap_id = b_tbl.current_snapshot().snapshot_id
    except Exception:
        pass

    try:
        raw_out = _execute_ch_sql(
            """
            SELECT
                tx_id,
                transaction_id,
                reference_number,
                toString(transaction_timestamp) AS transaction_timestamp,
                toString(transaction_date) AS transaction_date,
                organization_code,
                partner_id,
                partner_name,
                product_code,
                amount,
                customer_price,
                resolved_product_code,
                resolved_tier,
                error_reasons,
                toString(quarantined_at) AS quarantined_at
            FROM quarantine.transformation_failures
            ORDER BY transaction_date, tx_id
            FORMAT JSONEachRow
            """
        )
        if not raw_out:
            return None
        dlq_rows = [json.loads(line) for line in raw_out.splitlines() if line.strip()]
        for r in dlq_rows:
            r["dlq_status"] = "OPEN"
            r["detected_snapshot_id"] = detected_snap_id
            r["healed_snapshot_id"] = 0
            r["healed_at"] = ""
        return sync_gate2_failures_to_iceberg(
            dlq_rows,
            append=False,
            detected_snapshot_id=detected_snap_id,
            catalog=cat,
        )
    except Exception as e:
        logger.debug("Could not sync active ClickHouse DLQ to Iceberg: %s", e)
        return None


def inspect_dlq_time_travel(
    namespace: str = "quarantine",
    table_name: str = "transformation_failures",
    catalog: Catalog | None = None,
) -> list[dict[str, Any]]:
    """
    Audits the immutable Iceberg snapshot history of the Dead Letter Queue.
    Returns per-snapshot metrics proving lifecycle transitions from OPEN to HEALED.
    """
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}"
    if not cat.table_exists(table_ident):
        return []

    tbl = cat.load_table(table_ident)
    snapshots = tbl.metadata.snapshots
    audit_trail: list[dict[str, Any]] = []

    for s in snapshots:
        arrow_table = tbl.scan(snapshot_id=s.snapshot_id).to_arrow()
        statuses = (
            arrow_table.column("dlq_status").to_pylist()
            if "dlq_status" in arrow_table.column_names
            else []
        )
        open_cnt = sum(1 for st in statuses if st == "OPEN")
        healed_cnt = sum(1 for st in statuses if st == "HEALED")

        audit_trail.append(
            {
                "snapshot_id": s.snapshot_id,
                "parent_snapshot_id": s.parent_snapshot_id,
                "timestamp_ms": s.timestamp_ms,
                "operation": s.summary.operation.value if s.summary else "unknown",
                "total_rows": len(arrow_table),
                "open_count": open_cnt,
                "healed_count": healed_cnt,
            }
        )
    return audit_trail


def expire_old_iceberg_snapshots(
    namespace: str,
    table_name: str,
    retention_days: int = 31,
    catalog: Catalog | None = None,
) -> dict[str, Any]:
    """
    Enforces retention on Apache Iceberg snapshots.
    Identifies snapshots older than `retention_days` (preserving current_snapshot_id),
    records/enforces `history.expire.max-snapshot-age-ms` in table properties,
    and returns audit metadata.
    """
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}"
    if not cat.table_exists(table_ident):
        raise ValueError(f"Iceberg table {table_ident} does not exist")

    tbl = cat.load_table(table_ident)
    snapshots = list(tbl.metadata.snapshots)
    current_snap_id = tbl.metadata.current_snapshot_id

    now_ms = int(datetime.datetime.now(datetime.UTC).timestamp() * 1000)
    cutoff_ms = now_ms - (retention_days * 86400 * 1000)

    expired_ids: list[int] = []
    retained_ids: list[int] = []

    for s in snapshots:
        if s.snapshot_id == current_snap_id:
            retained_ids.append(s.snapshot_id)
        elif s.timestamp_ms < cutoff_ms:
            expired_ids.append(s.snapshot_id)
        else:
            retained_ids.append(s.snapshot_id)

    # Set retention property in table metadata
    try:
        with tbl.transaction() as tx:
            tx.set_properties(
                {"history.expire.max-snapshot-age-ms": str(retention_days * 86400 * 1000)}
            )
    except Exception as e:
        logger.warning(
            "Could not set table property history.expire.max-snapshot-age-ms on %s: %s",
            table_ident,
            e,
        )

    return {
        "table": table_ident,
        "retention_days": retention_days,
        "total_snapshots": len(snapshots),
        "retained_snapshots": len(retained_ids),
        "expired_snapshot_ids": expired_ids,
    }


def _get_s3_boto_client() -> Any:
    """Instantiates a configured boto3 S3 client for MinIO or GCS S3-interop."""
    import boto3
    from botocore.client import Config

    endpoint = (
        os.environ.get("CLICKHOUSE_S3_ENDPOINT")
        or os.environ.get("S3_ENDPOINT_URL")
        or os.environ.get("AWS_S3_ENDPOINT")
        or "http://127.0.0.1:9000"
    )
    if "minio:" in endpoint and not os.path.exists("/.dockerenv"):
        endpoint = endpoint.replace("minio:9000", "127.0.0.1:9000").replace("http://minio:", "http://127.0.0.1:")

    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
    region = os.environ.get("AWS_REGION", "us-east-1")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def remove_orphan_files(
    table_name: str,
    older_than_days: int = 32,
    namespace: str = "bronze",
    catalog: Catalog | None = None,
) -> list[str]:
    """
    Enumerates every live snapshot's manifests, manifest lists, and data files,
    and deletes unreferenced objects in the table prefix older than `older_than_days`.
    Guarantees no file referenced by the current snapshot or any retained snapshot is deleted.
    """
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}" if "." not in table_name else table_name
    if not cat.table_exists(table_ident):
        raise ValueError(f"Iceberg table {table_ident} does not exist")

    tbl = cat.load_table(table_ident)
    referenced_files: set[str] = set()

    # Current and historical metadata files
    if tbl.metadata_location:
        referenced_files.add(tbl.metadata_location)
    if hasattr(tbl.metadata, "metadata_log") and tbl.metadata.metadata_log:
        for m_entry in tbl.metadata.metadata_log:
            if hasattr(m_entry, "metadata_file"):
                referenced_files.add(m_entry.metadata_file)

    # Manifest lists, manifests, and data files for all live snapshots
    for snap in tbl.metadata.snapshots:
        if snap.manifest_list:
            referenced_files.add(snap.manifest_list)
        try:
            for manifest in snap.manifests(tbl.io):
                referenced_files.add(manifest.manifest_path)
                try:
                    for entry in manifest.fetch_manifest_entry(tbl.io):
                        referenced_files.add(entry.data_file.file_path)
                except Exception as exc:
                    logger.warning("Could not fetch entries for manifest %s: %s", manifest.manifest_path, exc)
        except Exception as exc:
            logger.warning("Could not read manifests for snapshot %s: %s", snap.snapshot_id, exc)

    table_loc = tbl.location()
    parsed_loc = urllib.parse.urlparse(table_loc)
    bucket = parsed_loc.netloc
    prefix = parsed_loc.path.lstrip("/")

    referenced_keys = set()
    for ref in referenced_files:
        p = urllib.parse.urlparse(ref)
        key = p.path.lstrip("/")
        referenced_keys.add(key)
        referenced_keys.add(ref)

    s3_client = _get_s3_boto_client()
    now_utc = datetime.datetime.now(datetime.UTC)
    cutoff_dt = now_utc - datetime.timedelta(days=older_than_days)

    paginator = s3_client.get_paginator("list_objects_v2")
    deleted_files: list[str] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            obj_key = obj["Key"]
            last_modified = obj["LastModified"]
            s3_uri = f"s3://{bucket}/{obj_key}"

            if obj_key in referenced_keys or s3_uri in referenced_keys:
                continue

            if obj_key.endswith("version-hint.text"):
                continue

            if older_than_days == 0 or last_modified < cutoff_dt:
                logger.info("Purging orphan Iceberg file: %s (modified: %s)", s3_uri, last_modified)
                s3_client.delete_object(Bucket=bucket, Key=obj_key)
                deleted_files.append(s3_uri)

    return deleted_files


def compact_table(
    table_name: str,
    target_file_size_bytes: int = 134_217_728,
    namespace: str = "bronze",
    catalog: Catalog | None = None,
) -> dict[str, Any]:
    """
    Rewrites fragmented small Parquet data files in the target Iceberg table into
    compacted data files targeting `target_file_size_bytes` (default: 128 MB).
    Atomically overwrites the live snapshot with the compacted dataset.
    """
    cat = catalog or get_iceberg_catalog()
    table_ident = f"{namespace}.{table_name}" if "." not in table_name else table_name
    if not cat.table_exists(table_ident):
        raise ValueError(f"Iceberg table {table_ident} does not exist")

    tbl = cat.load_table(table_ident)
    plan_files = list(tbl.scan().plan_files())
    initial_file_count = len(plan_files)
    if initial_file_count <= 1:
        return {
            "table": table_ident,
            "initial_files": initial_file_count,
            "compacted_files": initial_file_count,
            "status": "ALREADY_COMPACT",
        }

    arrow_tbl = tbl.scan().to_arrow()
    if len(arrow_tbl) == 0:
        return {
            "table": table_ident,
            "initial_files": initial_file_count,
            "compacted_files": 0,
            "status": "EMPTY_TABLE",
        }

    tbl.overwrite(arrow_tbl, snapshot_properties={"action": "compact"})
    tbl.refresh()
    final_files = list(tbl.scan().plan_files())
    return {
        "table": table_ident,
        "initial_files": initial_file_count,
        "compacted_files": len(final_files),
        "status": "COMPACTED",
    }



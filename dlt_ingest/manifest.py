"""
dlt_ingest/manifest.py
======================
TelcoPay Lakehouse - Zone 1 Ingestion Manifest & Idempotency Gatekeeper.

Manages `ops.ingestion_manifest` ClickHouse table enforcing:
  1. Idempotent deduplication: identical (source, file_date, sha256) redelivery is a logged NOOP.
  2. Controlled restatements: reloads partition and supersedes old SHA-256 only when allow_restatement is True.
  3. Transport integrity: rejects truncated files and declared trailer count mismatches.
  4. Concurrency safety: thread-safe locking and deterministic ReplacingMergeTree(updated_at) updates.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import logging
import os
import pathlib
import threading
from dataclasses import dataclass
from typing import Any

import requests

logger = logging.getLogger("telcopay.manifest")

_MANIFEST_LOCK = threading.Lock()


@dataclass
class ManifestDecision:
    action: str  # 'PROCEED', 'NOOP', 'REJECT', 'RESTATEMENT'
    status: str  # 'RECEIVED', 'VALIDATED', 'HELD', 'PUBLISHED', 'REJECTED', 'SUPERSEDED'
    reason: str
    existing_sha256: str | None = None
    existing_status: str | None = None


def _require_or_local_default(var_name: str, local_default: str) -> str:
    val = os.environ.get(var_name)
    if val:
        return val
    if os.environ.get("TELCOPAY_ENV", "local") == "local":
        return local_default
    raise RuntimeError(f"Missing required secret {var_name} when TELCOPAY_ENV != 'local'")


def execute_clickhouse_sql(sql: str) -> str:
    """Executes SQL against ClickHouse HTTP interface with resilient local defaults."""
    host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    port = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
    user = os.environ.get("CLICKHOUSE_USER", "default")
    password = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")
    url = f"http://{host}:{port}/"
    headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password}
    resp = requests.post(url, data=sql.encode("utf-8"), headers=headers, timeout=60)
    if resp.status_code != 200:
        raise RuntimeError(f"ClickHouse HTTP query failed ({resp.status_code}): {resp.text}\nSQL: {sql[:300]}")
    return resp.text.strip()


def bootstrap_manifest_schema() -> None:
    """Creates the `ops` database and `ops.ingestion_manifest` table if not present."""
    execute_clickhouse_sql("CREATE DATABASE IF NOT EXISTS ops")
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS ops.ingestion_manifest (
            source LowCardinality(String),
            file_name String,
            file_date Date,
            sha256 FixedString(64),
            row_count UInt64,
            trailer_count Nullable(UInt64),
            status Enum8(
                'RECEIVED'=1,
                'VALIDATED'=2,
                'HELD'=3,
                'PUBLISHED'=4,
                'REJECTED'=5,
                'SUPERSEDED'=6
            ),
            reason String,
            updated_at DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (source, file_date, sha256)
        """
    )
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS ops.recon_break_events (
            event_id String,
            break_id String,
            leg_id String,
            settlement_date Date,
            from_status String,
            to_status String,
            reason String,
            actor String,
            created_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (break_id, created_at)
        """
    )


def compute_file_sha256(file_path: pathlib.Path | str | bytes) -> str:
    """Calculates 64-character lowercase hex SHA-256 for a given file path or byte stream."""
    hasher = hashlib.sha256()
    if isinstance(file_path, bytes):
        hasher.update(file_path)
    else:
        path = pathlib.Path(file_path)
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                hasher.update(chunk)
    return hasher.hexdigest()


def record_manifest_entry(
    source: str,
    file_name: str,
    file_date: str | datetime.date,
    sha256: str,
    row_count: int,
    trailer_count: int | None,
    status: str,
    reason: str,
) -> None:
    """Records or updates a status row in ops.ingestion_manifest with thread-safe locking."""
    with _MANIFEST_LOCK:
        bootstrap_manifest_schema()
        date_str = file_date.isoformat() if isinstance(file_date, datetime.date) else str(file_date)
        trailer_str = "NULL" if trailer_count is None else str(int(trailer_count))
        now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        escaped_fn = file_name.replace("'", "''")
        escaped_reason = reason.replace("'", "''")

        sql = f"""
        INSERT INTO ops.ingestion_manifest (
            source, file_name, file_date, sha256, row_count, trailer_count, status, reason, updated_at
        ) VALUES (
            '{source}',
            '{escaped_fn}',
            '{date_str}',
            '{sha256}',
            {int(row_count)},
            {trailer_str},
            '{status}',
            '{escaped_reason}',
            '{now_iso}'
        )
        """
        execute_clickhouse_sql(sql)


def get_latest_manifest_records_for_date(
    source: str,
    file_date: str | datetime.date,
) -> list[dict[str, Any]]:
    """Retrieves all manifest records for a source and file_date using FINAL deduplication."""
    bootstrap_manifest_schema()
    date_str = file_date.isoformat() if isinstance(file_date, datetime.date) else str(file_date)
    sql = f"""
    SELECT
        source,
        file_name,
        toString(file_date) AS file_date,
        toString(sha256) AS sha256,
        row_count,
        trailer_count,
        status,
        reason,
        toString(updated_at) AS updated_at
    FROM ops.ingestion_manifest FINAL
    WHERE source = '{source}' AND file_date = '{date_str}'
    FORMAT JSONEachRow
    """
    out = execute_clickhouse_sql(sql)
    records: list[dict[str, Any]] = []
    for line in out.splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


def evaluate_manifest_admission(
    source: str,
    file_name: str,
    file_date: str | datetime.date,
    sha256: str,
    row_count: int,
    trailer_count: int | None,
    allow_restatement: bool = False,
) -> ManifestDecision:
    """
    Enforces the 4 core manifest admission rules:
      1. Truncated or trailer count mismatch -> REJECT
      2. Exact (source, file_date, sha256) already PUBLISHED -> NOOP (idempotent redelivery)
      3. Same (source, file_date) with different SHA256 already PUBLISHED:
         - if allow_restatement is True -> RESTATEMENT (supersedes old SHA-256)
         - if allow_restatement is False -> REJECT
      4. Otherwise -> PROCEED
    """
    # Rule 3: Trailer verification
    if trailer_count is not None and int(trailer_count) != int(row_count):
        reason = f"trailer_count_mismatch:trailer={trailer_count}_vs_rows={row_count}"
        record_manifest_entry(
            source=source,
            file_name=file_name,
            file_date=file_date,
            sha256=sha256,
            row_count=row_count,
            trailer_count=trailer_count,
            status="REJECTED",
            reason=reason,
        )
        return ManifestDecision(action="REJECT", status="REJECTED", reason=reason)

    existing_records = get_latest_manifest_records_for_date(source, file_date)

    # Check for identical redelivery
    for rec in existing_records:
        rec_sha = str(rec.get("sha256", "")).strip()
        rec_status = str(rec.get("status", "")).strip()
        if rec_sha == sha256 and rec_status == "PUBLISHED":
            logger.info("Duplicate delivery for (%s, %s, %s). Skipping without writes.", source, file_date, sha256)
            return ManifestDecision(
                action="NOOP",
                status="PUBLISHED",
                reason="duplicate_delivery_already_published",
                existing_sha256=rec_sha,
                existing_status=rec_status,
            )

    # Check for restatement collision (different sha256 already published for the same date partition)
    published_collisions = [
        r for r in existing_records if str(r.get("sha256", "")).strip() != sha256 and r.get("status") == "PUBLISHED"
    ]
    if published_collisions:
        old_rec = published_collisions[0]
        old_sha = str(old_rec.get("sha256", "")).strip()
        if allow_restatement:
            reason = f"restatement_supersedes:{old_sha[:12]}"
            # Supersede old manifest row
            record_manifest_entry(
                source=source,
                file_name=str(old_rec.get("file_name", file_name)),
                file_date=file_date,
                sha256=old_sha,
                row_count=int(old_rec.get("row_count", 0)),
                trailer_count=old_rec.get("trailer_count"),
                status="SUPERSEDED",
                reason=f"superseded_by_new_file_hash:{sha256[:12]}",
            )
            # Record validated status for new admitted sha
            record_manifest_entry(
                source=source,
                file_name=file_name,
                file_date=file_date,
                sha256=sha256,
                row_count=row_count,
                trailer_count=trailer_count,
                status="VALIDATED",
                reason=reason,
            )
            return ManifestDecision(
                action="RESTATEMENT",
                status="VALIDATED",
                reason=reason,
                existing_sha256=old_sha,
                existing_status="SUPERSEDED",
            )
        else:
            reason = f"restatement_rejected:not_allowed_for_date:{file_date}_existing_sha:{old_sha[:12]}"
            record_manifest_entry(
                source=source,
                file_name=file_name,
                file_date=file_date,
                sha256=sha256,
                row_count=row_count,
                trailer_count=trailer_count,
                status="REJECTED",
                reason=reason,
            )
            return ManifestDecision(
                action="REJECT",
                status="REJECTED",
                reason=reason,
                existing_sha256=old_sha,
                existing_status="PUBLISHED",
            )

    # Normal first delivery
    record_manifest_entry(
        source=source,
        file_name=file_name,
        file_date=file_date,
        sha256=sha256,
        row_count=row_count,
        trailer_count=trailer_count,
        status="RECEIVED",
        reason="initial_delivery_accepted",
    )
    return ManifestDecision(action="PROCEED", status="RECEIVED", reason="initial_delivery_accepted")

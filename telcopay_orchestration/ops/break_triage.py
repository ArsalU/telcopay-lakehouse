"""
telcopay_orchestration/ops/break_triage.py
==========================================
Production Break Lifecycle Triage Operations (Phase 4b.2).

Validates state transitions across `ops.recon_break_events` and exposes aging
summaries consumed by monitoring checks and operator triage workflows.
Canonical statuses align with `quarantine.recon_breaks`:
  - open
  - explained
  - adjusted
  - written_off
"""

from __future__ import annotations

import datetime
import json
import threading
import time
import uuid
from typing import Any

from dlt_ingest.manifest import bootstrap_manifest_schema
from scripts.seed_multi_source import execute_clickhouse_sql

_EVENT_SEQ_LOCK = threading.Lock()
_LAST_EVENT_NS = 0


def _next_monotonic_event_id() -> str:
    """Generates a strictly monotonic, lexicographically sortable event identifier."""
    global _LAST_EVENT_NS
    with _EVENT_SEQ_LOCK:
        now_ns = time.time_ns()
        if now_ns <= _LAST_EVENT_NS:
            now_ns = _LAST_EVENT_NS + 1
        _LAST_EVENT_NS = now_ns
    return f"EV-{now_ns:019d}-{uuid.uuid4().hex[:6].upper()}"

VALID_TRANSITIONS: dict[str, set[str]] = {
    "open": {"explained", "adjusted", "written_off"},
    "explained": {"open", "adjusted", "written_off"},
    "adjusted": {"open"},
    "written_off": set(),
}

ALL_BREAK_STATUSES: set[str] = set(VALID_TRANSITIONS.keys()) | {
    target for targets in VALID_TRANSITIONS.values() for target in targets
}


def _sql_escape(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "''")


def get_latest_break_status(break_id: str) -> str | None:
    """Fetches the latest status recorded in `ops.recon_break_events` for `break_id`."""
    bootstrap_manifest_schema()
    esc_id = _sql_escape(break_id)
    raw = execute_clickhouse_sql(
        f"""
        SELECT to_status
        FROM ops.recon_break_events
        WHERE break_id = '{esc_id}'
        ORDER BY created_at DESC, event_id DESC
        LIMIT 1
        """
    ).strip()
    return raw if raw else None


def transition_break_status(
    break_id: str,
    leg_id: str,
    settlement_date: str | datetime.date,
    to_status: str,
    reason: str,
    actor: str,
    from_status: str | None = None,
) -> dict[str, str]:
    """
    Validates and appends a break lifecycle transition event into `ops.recon_break_events`.

    Raises:
        ValueError: When `to_status` or the state transition `from_status -> to_status`
            violates `VALID_TRANSITIONS`, or when `reason` / `actor` is empty.
    """
    bootstrap_manifest_schema()
    if to_status not in ALL_BREAK_STATUSES:
        raise ValueError(f"Unsupported break status {to_status!r}; allowed: {sorted(ALL_BREAK_STATUSES)}")
    if not reason or not reason.strip():
        raise ValueError("Break transition requires a non-empty audit reason")
    if not actor or not actor.strip():
        raise ValueError("Break transition requires a non-empty actor")

    resolved_from = from_status
    if resolved_from is None:
        resolved_from = get_latest_break_status(break_id) or "open"

    if resolved_from not in VALID_TRANSITIONS:
        raise ValueError(f"Unknown current break status {resolved_from!r}")
    if to_status not in VALID_TRANSITIONS[resolved_from]:
        raise ValueError(
            f"Invalid break status transition {resolved_from!r} -> {to_status!r} for break {break_id!r}"
        )

    date_str = settlement_date.isoformat() if isinstance(settlement_date, datetime.date) else str(settlement_date)
    event_id = _next_monotonic_event_id()

    execute_clickhouse_sql(
        f"""
        INSERT INTO ops.recon_break_events
        (event_id, break_id, leg_id, settlement_date, from_status, to_status, reason, actor, created_at)
        VALUES (
            '{_sql_escape(event_id)}',
            '{_sql_escape(break_id)}',
            '{_sql_escape(leg_id)}',
            toDate('{_sql_escape(date_str)}'),
            '{_sql_escape(resolved_from)}',
            '{_sql_escape(to_status)}',
            '{_sql_escape(reason.strip())}',
            '{_sql_escape(actor.strip())}',
            now()
        )
        """
    )

    return {
        "event_id": event_id,
        "break_id": break_id,
        "leg_id": leg_id,
        "settlement_date": date_str,
        "from_status": resolved_from,
        "to_status": to_status,
        "reason": reason.strip(),
        "actor": actor.strip(),
    }


def get_break_aging_buckets() -> dict[str, int]:
    """Returns open break counts across aging buckets from `quarantine.recon_breaks`."""
    buckets = {"0-1d": 0, "2-3d": 0, "4-7d": 0, "8+d": 0}
    raw = execute_clickhouse_sql(
        """
        SELECT aging_bucket, count() AS cnt
        FROM quarantine.recon_breaks FINAL
        WHERE status = 'open'
        GROUP BY aging_bucket
        FORMAT JSONEachRow
        """
    )
    for line in raw.splitlines():
        if line.strip():
            row: dict[str, Any] = json.loads(line)
            bucket = str(row.get("aging_bucket", ""))
            if bucket in buckets:
                buckets[bucket] = int(row.get("cnt", 0))
    return buckets


__all__ = [
    "ALL_BREAK_STATUSES",
    "VALID_TRANSITIONS",
    "get_break_aging_buckets",
    "get_latest_break_status",
    "transition_break_status",
]

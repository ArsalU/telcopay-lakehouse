"""
telcopay_orchestration/utils/clickhouse.py
==========================================
TelcoPay Lakehouse - Shared Parameterized ClickHouse Client & Query Helper
Provides centralized client factory and injection-safe parameterized execution (Phase 2.6).
"""

from __future__ import annotations

import json
import logging
import os
import urllib.parse
import urllib.request
from typing import Any

from ledger.config import _require_or_local_default

logger = logging.getLogger("TelcoPayClickHouse")

_CLIENT_INSTANCE: Any = None


def get_clickhouse_client():
    """Returns a shared, configured clickhouse-connect Client instance."""
    global _CLIENT_INSTANCE
    if _CLIENT_INSTANCE is not None:
        return _CLIENT_INSTANCE

    import clickhouse_connect

    host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    port = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
    username = os.environ.get("CLICKHOUSE_USER", "default")
    password = _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")
    database = os.environ.get("CLICKHOUSE_DB", "default")

    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=username,
        password=password,
        database=database,
    )
    _CLIENT_INSTANCE = client
    return client


def execute_clickhouse_query(
    sql: str,
    parameters: dict[str, Any] | None = None,
) -> Any:
    """Executes a parameterized SQL query against ClickHouse using clickhouse-connect."""
    client = get_clickhouse_client()
    return client.query(sql, parameters=parameters)


def execute_clickhouse_sql(
    sql: str,
    parameters: dict[str, Any] | None = None,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
) -> str:
    """
    Executes a SQL query via HTTP POST, supporting parameterized queries or raw DDL.
    Provides backward-compatible drop-in replacement with error handling and retry safety.
    """
    ch_host = host or os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    ch_port = port or int(os.environ.get("CLICKHOUSE_PORT", "8123"))
    ch_user = user or os.environ.get("CLICKHOUSE_USER", "default")
    ch_pass = password or _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")

    query_params: dict[str, str] = {
        "user": ch_user,
        "password": ch_pass,
    }
    if parameters:
        for k, v in parameters.items():
            query_params[f"param_{k}"] = str(v)

    query_str = urllib.parse.urlencode(query_params)
    url = f"http://{ch_host}:{ch_port}/?{query_str}"
    data = sql.encode("utf-8")

    req = urllib.request.Request(url, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=600) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"ClickHouse HTTP {e.code} error: {body}") from e


def query_clickhouse_json(
    sql: str,
    parameters: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Executes a parameterized query and returns parsed JSONEachRow rows."""
    clean_sql = sql.strip()
    if not clean_sql.endswith("FORMAT JSONEachRow"):
        clean_sql = f"{clean_sql}\nFORMAT JSONEachRow"
    raw = execute_clickhouse_sql(clean_sql, parameters=parameters)
    return [json.loads(line) for line in raw.splitlines() if line.strip()]

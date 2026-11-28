"""
telcopay_orchestration/resources/clickhouse.py
==============================================
Centralized ClickHouse ConfigurableResource for TelcoPay Lakehouse.
"""

from __future__ import annotations

import os
from typing import Any

from dagster import ConfigurableResource
from pydantic import Field

from ledger.config import _require_or_local_default


def _default_ch_host() -> str:
    return os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")


def _default_ch_port() -> int:
    return int(os.environ.get("CLICKHOUSE_PORT", "8123"))


def _default_ch_user() -> str:
    return os.environ.get("CLICKHOUSE_USER", "default")


def _default_ch_password() -> str:
    return _require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse")


def _default_ch_db() -> str:
    return os.environ.get("CLICKHOUSE_DB", "analytics")


class ClickHouseResource(ConfigurableResource):
    """
    Dagster ConfigurableResource for connecting to the ClickHouse analytical warehouse.
    Resolves host/port/credentials from environment variables per Guardrail G-03.
    """

    host: str = Field(default_factory=_default_ch_host)
    port: int = Field(default_factory=_default_ch_port)
    username: str = Field(default_factory=_default_ch_user)
    password: str = Field(default_factory=_default_ch_password)
    database: str = Field(default_factory=_default_ch_db)

    def get_client(self):
        """Returns a configured clickhouse-connect client."""
        import clickhouse_connect

        return clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
            database=self.database,
        )

    def query(self, sql: str, parameters: dict | None = None) -> Any:
        """Executes a query against ClickHouse and returns the result."""
        client = self.get_client()
        return client.query(sql, parameters=parameters)

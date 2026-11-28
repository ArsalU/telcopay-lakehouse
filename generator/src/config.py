"""
generator/src/config.py
=======================
Configuration parser for TelcoPay Lakehouse Stream Generator supporting environment variables and CLI arguments.
"""

import argparse
import os
from dataclasses import dataclass
from datetime import datetime

from dotenv import load_dotenv

from ledger.config import _require_or_local_default

load_dotenv()


@dataclass
class GeneratorConfig:
    mode: str
    sink: str
    clock: str
    emit_interval: int
    scale: float
    start_date: str | None
    end_date: str | None
    virtual_start: datetime

    # S3 / MinIO / GCS
    storage_backend: str
    s3_endpoint_url: str
    s3_access_key: str
    s3_secret_key: str
    bucket_name: str
    storage_prefix: str

    # PostgreSQL
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str

    # ClickHouse
    clickhouse_host: str
    clickhouse_port: int
    clickhouse_user: str
    clickhouse_password: str
    clickhouse_db: str


def parse_args() -> GeneratorConfig:
    parser = argparse.ArgumentParser(description="TelcoPay Lakehouse Stream Generator")
    parser.add_argument(
        "--mode",
        choices=["daemon", "backfill", "stress-7day"],
        default=os.getenv("MODE", "daemon"),
        help="Execution mode: continuous daemon, historical backfill, or 10M 7-day stress simulation",
    )
    parser.add_argument(
        "--sink",
        choices=["s3", "postgres"],
        default=os.getenv("SINK", "s3"),
        help="Target sink: MinIO/S3 Parquet or PostgreSQL OLTP table",
    )
    parser.add_argument(
        "--clock",
        choices=["virtual", "wallclock"],
        default=os.getenv("CLOCK_MODE", "virtual"),
        help="Clock mode: virtual continuing from 2026-06-01 or live wallclock",
    )
    parser.add_argument(
        "--emit-interval",
        type=int,
        default=int(os.getenv("EMIT_INTERVAL_SECONDS", "180")),
        help="Interval in seconds between micro-batches in daemon mode",
    )
    parser.add_argument(
        "--scale", type=float, default=float(os.getenv("SCALE", "1.0")), help="Scale multiplier for generated volume"
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default=os.getenv("START_DATE", "2026-06-01"),
        help="Start date for backfill mode (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--end-date",
        type=str,
        default=os.getenv("END_DATE", "2026-06-03"),
        help="End date for backfill mode (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--virtual-start",
        type=str,
        default=os.getenv("VIRTUAL_START", "2026-06-01 00:00:00"),
        help="Starting timestamp for virtual clock mode (YYYY-MM-DD HH:MM:SS)",
    )

    args = parser.parse_args()

    try:
        virtual_dt = datetime.strptime(args.virtual_start, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        virtual_dt = datetime(2026, 6, 1, 0, 0, 0)

    return GeneratorConfig(
        mode=args.mode,
        sink=args.sink,
        clock=args.clock,
        emit_interval=args.emit_interval,
        scale=args.scale,
        start_date=args.start_date,
        end_date=args.end_date,
        virtual_start=virtual_dt,
        storage_backend=os.getenv("STORAGE_BACKEND", "s3"),
        s3_endpoint_url=os.getenv("S3_ENDPOINT_URL", os.getenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")),
        s3_access_key=os.getenv("S3_ACCESS_KEY") or _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin"),
        s3_secret_key=os.getenv("S3_SECRET_KEY") or _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        bucket_name=os.getenv("BUCKET_NAME", "telcopay-data-lake-raw"),
        storage_prefix=os.getenv("STORAGE_PREFIX", "bronze/core_transactions"),
        postgres_host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5434")),
        postgres_db=os.getenv("POSTGRES_DB", "telcopay_oltp"),
        postgres_user=os.getenv("POSTGRES_USER", "oltp_admin"),
        postgres_password=_require_or_local_default("POSTGRES_PASSWORD", "oltp_secret"),
        clickhouse_host=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"),
        clickhouse_port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        clickhouse_user=os.getenv("CLICKHOUSE_USER", "default"),
        clickhouse_password=_require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse"),
        clickhouse_db=os.getenv("CLICKHOUSE_DB", "default"),
    )

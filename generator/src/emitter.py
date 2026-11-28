"""
generator/src/emitter.py
========================
Serializes transaction micro-batches into canonical 29-column PyArrow Parquet tables
and streams them in-memory to MinIO S3 (or batches into PostgreSQL OLTP).
"""

import logging
import uuid
from datetime import datetime

import psycopg2
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from psycopg2.extras import execute_values

from .config import GeneratorConfig

logger = logging.getLogger("generator.emitter")

# Canonical 29-column Bronze schema matching stg_transactions.sql
BRONZE_ARROW_SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("date", pa.string()),
        ("transaction_time", pa.timestamp("ms")),
        ("mitra_id", pa.string()),
        ("nama_mitra", pa.string()),
        ("customer_id", pa.string()),
        ("nama_customer", pa.string()),
        ("id_biller", pa.string()),
        ("refnumber", pa.string()),
        ("organization_code", pa.string()),
        ("msisdn", pa.string()),
        ("hpp", pa.float64()),
        ("amount", pa.float64()),
        ("customer_price", pa.float64()),
        ("mitra_fee", pa.float64()),
        ("product_id", pa.string()),
        ("product_price_name", pa.string()),
        ("status_code", pa.string()),
        ("rc", pa.string()),
        ("rc_desc", pa.string()),
        ("status", pa.string()),
        ("voucher_code", pa.string()),
        ("transaction_id", pa.string()),
        ("product_type", pa.string()),
        ("source_sheet_status", pa.string()),
        ("source_file_origin", pa.string()),
        ("created_at", pa.timestamp("ms")),
        ("_dlt_load_id", pa.string()),
        ("_dlt_id", pa.string()),
    ]
)


class StreamEmitter:
    def __init__(self, config: GeneratorConfig):
        self.config = config
        self._init_s3_fs()

    def _init_s3_fs(self):
        if (
            getattr(self.config, "storage_backend", "s3") == "gcs"
            or "storage.googleapis.com" in self.config.s3_endpoint_url
        ):
            self.s3_fs = pafs.GcsFileSystem()
            logger.info("Initialized native PyArrow GcsFileSystem for Google Cloud Storage lakehouse.")
            return

        endpoint = self.config.s3_endpoint_url
        scheme = "http"
        if "://" in endpoint:
            parts = endpoint.split("://", 1)
            scheme = parts[0]
            endpoint = parts[1]

        self.s3_fs = pafs.S3FileSystem(
            access_key=self.config.s3_access_key,
            secret_key=self.config.s3_secret_key,
            endpoint_override=endpoint,
            scheme=scheme,
        )

    def emit_s3(self, rows: list[dict], partition_date: str) -> str:
        """
        Builds Arrow Table in-memory, serializes to Snappy Parquet,
        and uploads directly to MinIO/S3 via native PyArrow S3FileSystem.
        """
        table = pa.Table.from_pylist(rows, schema=BRONZE_ARROW_SCHEMA)

        batch_uuid = uuid.uuid4().hex[:8]
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        s3_key = f"{self.config.storage_prefix}/stream_{partition_date.replace('-', '')}_{timestamp_str}_{batch_uuid}.parquet"
        full_dest = f"{self.config.bucket_name}/{s3_key}"

        pq.write_table(table, full_dest, filesystem=self.s3_fs, compression="snappy")
        logger.info("Emitted %d rows to s3://%s", len(rows), full_dest)
        return s3_key

    def emit_arrow_table(self, table: pa.Table, partition_date: str, suffix: str = "") -> str:
        """
        Directly uploads a pre-assembled PyArrow Table to MinIO/S3 via native S3FileSystem.
        Bypasses row-by-row Python dictionary serialization for maximum vector performance.
        """
        batch_uuid = uuid.uuid4().hex[:8]
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        suffix_str = f"_{suffix}" if suffix else ""
        s3_key = f"{self.config.storage_prefix}/stream_{partition_date.replace('-', '')}_{timestamp_str}{suffix_str}_{batch_uuid}.parquet"
        full_dest = f"{self.config.bucket_name}/{s3_key}"

        pq.write_table(table, full_dest, filesystem=self.s3_fs, compression="snappy")
        logger.info("Emitted %d rows vectorized to s3://%s", len(table), full_dest)
        return s3_key

    def emit_postgres(self, rows: list[dict]) -> int:
        """Inserts batch directly into upstream PostgreSQL public.core_transactions."""
        conn = psycopg2.connect(
            host=self.config.postgres_host,
            port=self.config.postgres_port,
            dbname=self.config.postgres_db,
            user=self.config.postgres_user,
            password=self.config.postgres_password,
        )
        try:
            with conn.cursor() as cur:
                columns = list(BRONZE_ARROW_SCHEMA.names)
                insert_query = f"""
                    INSERT INTO public.core_transactions ({", ".join(columns)})
                    VALUES %s
                """
                values = [[row.get(col) for col in columns] for row in rows]
                execute_values(cur, insert_query, values, page_size=1000)
                conn.commit()
            logger.info("Inserted %d rows into PostgreSQL public.core_transactions.", len(rows))
            return len(rows)
        finally:
            conn.close()

    def emit(self, rows: list[dict], partition_date: str):
        if self.config.sink == "postgres":
            return self.emit_postgres(rows)
        else:
            return self.emit_s3(rows, partition_date)

"""
tests/conftest.py
=================
Shared Pytest Fixtures for TelcoPay Lakehouse Testing Suite.
Provides session-scoped ClickHouse & MinIO client connections, controlled micro-batch injection,
and automated teardown.
"""

from __future__ import annotations

import datetime
import os
import subprocess
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs

if os.getenv("TELCOPAY_ENV", "local") == "local":
    os.environ.setdefault("CLICKHOUSE_PASSWORD", "clickhouse")
    os.environ.setdefault("CLICKHOUSE_USER", "default")
    os.environ.setdefault("CLICKHOUSE_HOST", "127.0.0.1")
    os.environ.setdefault("CLICKHOUSE_PORT", "8123")
    os.environ.setdefault("AWS_ACCESS_KEY_ID", "minioadmin")
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "minioadmin")
    os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    os.environ.setdefault("CLICKHOUSE_S3_ENDPOINT", "http://minio:9000")

from ledger.config import _require_or_local_default

TEST_DATE = "2024-06-25"
TEST_TIMESTAMP = datetime.datetime.strptime(f"{TEST_DATE} 12:00:00", "%Y-%m-%d %H:%M:%S")


@pytest.fixture(scope="session")
def clickhouse_client():
    """Provides a managed ClickHouse client connection for the test session."""
    import clickhouse_connect

    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=_require_or_local_default("CLICKHOUSE_PASSWORD", "clickhouse"),
        database=os.environ.get("CLICKHOUSE_DB", "analytics"),
    )
    yield client
    client.close()


@pytest.fixture(scope="session")
def minio_fs():
    """Provides a PyArrow S3FileSystem connected to MinIO Bronze bucket."""
    return fs.S3FileSystem(
        access_key=_require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin"),
        secret_key=_require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        endpoint_override=os.environ.get("S3_ENDPOINT_URL", "http://127.0.0.1:9000"),
        scheme="http",
    )


@pytest.fixture(scope="session")
def edge_case_context(clickhouse_client, minio_fs):
    """
    Session-scoped fixture that builds, emits, and executes dbt build for
    the 9 controlled adversarial edge cases against partition 2024-06-25.
    Automatically cleans up landed test files upon session completion.
    """
    dedup_uuid = f"PYTEST-DEDUP-{uuid.uuid4().hex[:8]}"

    rows = [
        # 1. Regex Rule 1: Starts with 6281 -> TELCOPAY
        {
            "id": 900001,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-REG1-001",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345678",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-REG1-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 2. Regex Rule 2: SwitchNet B2B Gateway -> BUCKET_SWITCHING_B2B
        {
            "id": 900002,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_SWITCH_08",
            "nama_mitra": "SwitchNet B2B Gateway",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-REG2-002",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345679",
            "hpp": 48500.0,
            "amount": 50050.0,
            "customer_price": 50050.0,
            "mitra_fee": 500.0,
            "product_id": "TP-PULSA-50K",
            "product_price_name": "CoreTelco Airtime 50K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-REG2-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 3. Regex Rule 3: Regional West -> BUCKET_REGIONAL
        {
            "id": 900003,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "TelcoPay Regional West",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-REG3-003",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345680",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-REG3-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 4. Regex Fallback: Unknown code -> preserved unchanged
        {
            "id": 900004,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-REG4-004",
            "organization_code": "UNKNOWN_BILLER_99",
            "msisdn": "628112345681",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-REG4-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 5. Deduplication: First emission of DEDUP_UUID
        {
            "id": 900005,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-DEDUP-005A",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345682",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": dedup_uuid,
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 6. Deduplication: Second emission (replay) of DEDUP_UUID
        {
            "id": 900006,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP + datetime.timedelta(seconds=5),
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-DEDUP-005B",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345682",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": dedup_uuid,
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now() + datetime.timedelta(seconds=5),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 7. Natural Failure: status_code='05', source_sheet_status='FAILED'
        {
            "id": 900007,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-FAIL-007",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345683",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "05",
            "rc": "05",
            "rc_desc": "DO NOT HONOR",
            "status": "FAILED",
            "voucher_code": "",
            "transaction_id": f"TEST-FAIL-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "FAILED",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 8. Gate 1 DLQ: Missing organization_code (empty string)
        {
            "id": 900008,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "C000048",
            "nama_customer": "ShopAgora Marketplace",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-G1-008",
            "organization_code": "",
            "msisdn": "628112345684",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-G1-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
        # 9. Gate 2 DLQ: Orphan customer unmapped in dim_customer
        {
            "id": 900009,
            "date": TEST_DATE,
            "transaction_time": TEST_TIMESTAMP,
            "mitra_id": "PTR_MART_07",
            "nama_mitra": "MiniMart Retail Mock",
            "customer_id": "CUST_INVALID_999",
            "nama_customer": "ORPHAN_CORP_ERR_99",
            "id_biller": "BILLER_CORETELCO",
            "refnumber": "REF-G2-009",
            "organization_code": "TELCOPAY",
            "msisdn": "628112345685",
            "hpp": 24250.0,
            "amount": 25100.0,
            "customer_price": 25100.0,
            "mitra_fee": 300.0,
            "product_id": "TP-PULSA-25K",
            "product_price_name": "CoreTelco Airtime 25K",
            "status_code": "00",
            "rc": "00",
            "rc_desc": "SUCCESS",
            "status": "SUCCESS",
            "voucher_code": "",
            "transaction_id": f"TEST-G2-{uuid.uuid4().hex[:6]}",
            "product_type": "PULSA",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "test_suite",
            "created_at": datetime.datetime.now(),
            "_dlt_load_id": "TEST_LOAD",
            "_dlt_id": str(uuid.uuid4()),
        },
    ]

    target_path = f"telcopay-data-lake-raw/bronze/core_transactions/test_edge_cases_{TEST_DATE}.parquet"
    table = pa.Table.from_pylist(rows)
    with minio_fs.open_output_stream(target_path) as out_stream:
        pq.write_table(table, out_stream, compression="snappy")

    cmd = [
        "dbt",
        "build",
        "--project-dir",
        "dbt_telcopay",
        "--profiles-dir",
        "dbt_telcopay",
        "--threads",
        "1",
        "--vars",
        f'{{"execution_date": "{TEST_DATE}"}}',
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, env=os.environ)
    if res.returncode != 0:
        pytest.fail(f"dbt build failed during test setup:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")

    context = {
        "partition_date": TEST_DATE,
        "dedup_uuid": dedup_uuid,
    }

    yield context

    try:
        minio_fs.delete_file(target_path)
    except Exception:
        pass

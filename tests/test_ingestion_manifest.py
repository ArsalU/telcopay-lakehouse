"""
tests/test_ingestion_manifest.py
================================
Unit and integration tests for Task 2b.1 - Ingestion Manifest & Idempotency Gatekeeper.
Validates:
  1. Idempotent deduplication: identical file redelivery is a logged NOOP without table writes.
  2. Trailer count verification: mismatch between header/trailer and actual line count rejects file.
  3. Controlled restatements: when allow_restatement is True, previous published manifest is SUPERSEDED;
     when False, restatement collision is REJECTED.
  4. Concurrency safety: concurrent manifest admission requests maintain consistency.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import uuid

import pytest

from dlt_ingest.manifest import (
    bootstrap_manifest_schema,
    compute_file_sha256,
    evaluate_manifest_admission,
    get_latest_manifest_records_for_date,
    record_manifest_entry,
)


@pytest.fixture(autouse=True)
def ensure_manifest_table():
    bootstrap_manifest_schema()


def test_compute_file_sha256(tmp_path):
    f = tmp_path / "test.csv"
    f.write_text("tx_id,amount\nTX001,1000\n", encoding="utf-8")
    sha1 = compute_file_sha256(f)
    assert len(sha1) == 64
    assert sha1 == compute_file_sha256(f.read_bytes())


def test_trailer_mismatch_rejection():
    source = f"TEST_TRAILER_{uuid.uuid4().hex[:6]}"
    file_date = datetime.date(2026, 6, 1)
    sha256 = "a" * 64

    # Trailer declares 100 rows, but payload has 95
    decision = evaluate_manifest_admission(
        source=source,
        file_name="trailer_mismatch.csv",
        file_date=file_date,
        sha256=sha256,
        row_count=95,
        trailer_count=100,
        allow_restatement=False,
    )

    assert decision.action == "REJECT"
    assert decision.status == "REJECTED"
    assert "trailer_count_mismatch" in decision.reason

    # Verify ClickHouse record
    records = get_latest_manifest_records_for_date(source, file_date)
    assert any(r["status"] == "REJECTED" and "trailer_count_mismatch" in r["reason"] for r in records)


def test_duplicate_delivery_idempotency_noop():
    source = f"TEST_DUP_{uuid.uuid4().hex[:6]}"
    file_date = datetime.date(2026, 6, 2)
    sha256 = "b" * 64

    # Initial admission -> PROCEED
    dec1 = evaluate_manifest_admission(
        source=source,
        file_name="source_20260602.csv",
        file_date=file_date,
        sha256=sha256,
        row_count=50,
        trailer_count=50,
        allow_restatement=False,
    )
    assert dec1.action == "PROCEED"

    # Simulate pipeline completing and marking it PUBLISHED
    record_manifest_entry(
        source=source,
        file_name="source_20260602.csv",
        file_date=file_date,
        sha256=sha256,
        row_count=50,
        trailer_count=50,
        status="PUBLISHED",
        reason="initial_publish_success",
    )

    # Redelivery of identical file
    dec2 = evaluate_manifest_admission(
        source=source,
        file_name="source_20260602.csv",
        file_date=file_date,
        sha256=sha256,
        row_count=50,
        trailer_count=50,
        allow_restatement=False,
    )
    assert dec2.action == "NOOP"
    assert dec2.status == "PUBLISHED"
    assert "duplicate_delivery" in dec2.reason


def test_restatement_handling():
    source = f"TEST_RESTATE_{uuid.uuid4().hex[:6]}"
    file_date = datetime.date(2026, 6, 3)
    sha_orig = "c" * 64
    sha_restated = "d" * 64

    # Publish original version
    record_manifest_entry(
        source=source,
        file_name="batch_v1.csv",
        file_date=file_date,
        sha256=sha_orig,
        row_count=100,
        trailer_count=100,
        status="PUBLISHED",
        reason="initial_load",
    )

    # Restatement attempt with allow_restatement=False -> REJECT
    dec_reject = evaluate_manifest_admission(
        source=source,
        file_name="batch_v2.csv",
        file_date=file_date,
        sha256=sha_restated,
        row_count=105,
        trailer_count=105,
        allow_restatement=False,
    )
    assert dec_reject.action == "REJECT"
    assert dec_reject.status == "REJECTED"
    assert "restatement_rejected" in dec_reject.reason

    # Restatement attempt with allow_restatement=True -> RESTATEMENT & SUPERSEDED
    dec_accept = evaluate_manifest_admission(
        source=source,
        file_name="batch_v2.csv",
        file_date=file_date,
        sha256=sha_restated,
        row_count=105,
        trailer_count=105,
        allow_restatement=True,
    )
    assert dec_accept.action == "RESTATEMENT"
    assert dec_accept.status == "VALIDATED"
    assert dec_accept.existing_sha256 == sha_orig

    # Verify original record is now SUPERSEDED
    records = get_latest_manifest_records_for_date(source, file_date)
    orig_rec = next(r for r in records if r["sha256"] == sha_orig)
    assert orig_rec["status"] == "SUPERSEDED"


def test_concurrent_manifest_evaluations():
    source = f"TEST_CONCUR_{uuid.uuid4().hex[:6]}"
    file_date = datetime.date(2026, 6, 4)
    sha256 = "e" * 64

    def call_evaluate():
        return evaluate_manifest_admission(
            source=source,
            file_name="concurrent.csv",
            file_date=file_date,
            sha256=sha256,
            row_count=10,
            trailer_count=10,
            allow_restatement=False,
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(call_evaluate) for _ in range(5)]
        results = [f.result() for f in futures]

    # Every concurrent admission should return PROCEED since neither is published yet
    assert all(r.action == "PROCEED" for r in results)

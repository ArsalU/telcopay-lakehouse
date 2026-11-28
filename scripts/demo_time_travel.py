#!/usr/bin/env python3
"""
scripts/demo_time_travel.py
===========================
TelcoPay Lakehouse - Apache Iceberg Time-Travel Audit Demo (Item 3.3 / V3.F)

Demonstrates point-in-time time-travel querying on the authoritative Apache Iceberg
bronze table (`bronze.transactions`) on MinIO/GCS S3 object storage:
  1. Inspects the immutable snapshot history & commit lineage.
  2. Queries earlier vs. current snapshots using Iceberg time travel.
  3. Explains and demonstrates the DLQ forensic auditing and self-healing replay use case.
"""

from __future__ import annotations

import datetime
import pathlib
import sys

# Ensure repo root is on sys.path
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dlt_ingest.iceberg_catalog import (
    commit_rows_to_iceberg,
    get_iceberg_catalog,
    get_iceberg_snapshots,
    load_iceberg_table,
    query_iceberg_time_travel,
)


def main() -> int:
    print("=" * 80)
    print("  TELCOPAY LAKEHOUSE - APACHE ICEBERG TIME-TRAVEL AUDIT DEMO")
    print("=" * 80)

    cat = get_iceberg_catalog()
    table_ident = "bronze.transactions"

    if not cat.table_exists(table_ident):
        print(f"[FAIL] Table {table_ident} does not exist.")
        return 1

    tbl = load_iceberg_table("bronze", "transactions", catalog=cat)
    snapshots = get_iceberg_snapshots("bronze", "transactions", catalog=cat)

    print(f"\n[1/3] Apache Iceberg Table: `{table_ident}`")
    print(f"      Location: {tbl.location()}")
    print(f"      Total Retained Snapshots: {len(snapshots)}")

    header = f"      {'Snapshot ID':<22} | {'Operation':<10} | {'Committed Timestamp (UTC)':<24} | {'Parent Snapshot'}"
    print("\n" + header)
    print("      " + "-" * (len(header) - 6))

    for s in snapshots:
        ts = datetime.datetime.fromtimestamp(s["timestamp_ms"] / 1000.0, tz=datetime.UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
        parent = str(s["parent_snapshot_id"]) if s["parent_snapshot_id"] else "None (Initial)"
        print(f"      {s['snapshot_id']:<22} | {s['operation']:<10} | {ts:<24} | {parent}")

    # If only 1 snapshot exists, append a transient audit batch to demonstrate multi-snapshot time travel
    if len(snapshots) < 2:
        print("\n[*] Only 1 snapshot present. Committing a transient audit batch to demonstrate time travel...")
        sample_row = {
            "tx_id": "TP-TIMETRAVEL-AUDIT-001",
            "transaction_id": "TP-TIMETRAVEL-AUDIT-001",
            "reference_number": "REF-AUDIT-001",
            "transaction_timestamp": "2026-06-30 12:00:00",
            "transaction_date": "2026-06-30",
            "organization_code": "TELCOPAY",
            "partner_id": "PTR_ECOMM_01",
            "partner_name": "ShopAgora Marketplace",
            "customer_id": "CUST-001",
            "customer_name": "Customer 1",
            "biller_code": "BILLER_CORETELCO",
            "msisdn": "628110000001",
            "product_code": "TP-PULSA-10K",
            "product_name": "CoreTelco Airtime 10K",
            "product_category": "PULSA",
            "amount": 10000.00,
            "customer_price": 10000.00,
            "hpp": 9700.00,
            "wholesale_cost_hpp": 9700.00,
            "mitra_fee": 100.00,
            "status_code": "00",
            "status": "SUCCESS",
            "source_sheet_status": "SUCCESS",
            "source_file_origin": "DEMO_TIME_TRAVEL",
            "voucher_code": "",
            "ledger_journal_id": "",
            "record_revision": 0,
        }
        commit_rows_to_iceberg("bronze", "transactions", [sample_row], append=True, catalog=cat)
        snapshots = get_iceberg_snapshots("bronze", "transactions", catalog=cat)

    earlier_snap = snapshots[0]["snapshot_id"]
    latest_snap = snapshots[-1]["snapshot_id"]

    print("\n[2/3] Point-in-Time Time-Travel Query Execution:")
    print(f"      Scanning Snapshot A (Earliest): {earlier_snap}")
    tbl_a = query_iceberg_time_travel("bronze", "transactions", snapshot_id=earlier_snap, catalog=cat)
    count_a = len(tbl_a)
    print(f"      -> Snapshot A Row Count: {count_a:,} records")

    print(f"      Scanning Snapshot B (Latest):   {latest_snap}")
    tbl_b = query_iceberg_time_travel("bronze", "transactions", snapshot_id=latest_snap, catalog=cat)
    count_b = len(tbl_b)
    print(f"      -> Snapshot B Row Count: {count_b:,} records")

    # 3. Document DLQ Forensic Use Case
    print("\n[3/3] DLQ Forensic & Self-Healing Replay Use Case:")
    print("      In TelcoPay Lakehouse, Apache Iceberg time-travel provides:")
    print("      1. Immutable Audit Trail: Every raw ingestion batch is recorded as an immutable snapshot.")
    print("      2. Zero-Data-Loss Forensics: If a bug in transformation or downstream dbt drops rows,")
    print("         data engineers can scan the exact snapshot ID from when the data was ingested.")
    print("      3. Deterministic DLQ Replay: Healed transactions can be joined against the historical snapshot")
    print("         to ensure that only uncorrupted versions are promoted into the serving layer.")

    print(f"\n>>> [PASS] Apache Iceberg Time-Travel Demonstrated Successfully (Snapshots: {earlier_snap} -> {latest_snap}) <<<\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

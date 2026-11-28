"""
scripts/ingest_lookups_gcs.py
==============================
Exports TelcoPay Lakehouse SCD Type 2 master lookup tables (`catalog_products`
and `partner_tiers`) from PostgreSQL (`telcopay_oltp`) into MinIO / S3 Bronze storage
as Snappy-compressed Parquet files. Zero `.xlsx` dependencies.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from generator.simulators.master_api_service import export_lookups_to_minio


def main() -> None:
    bucket_name = os.getenv("BUCKET_NAME", "telcopay-data-lake-raw")
    res = export_lookups_to_minio(bucket_name=bucket_name)
    print(
        f"Uploaded catalog_products ({res['catalog_products_count']} rows) and "
        f"partner_tiers ({res['partner_tiers_count']} rows) to {bucket_name}."
    )


if __name__ == "__main__":
    main()

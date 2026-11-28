"""
TelcoPay Lakehouse - Source 2: Enterprise Master Data & SCD2 FastAPI Service (:8001)
=========================================================================================
Exposes REST endpoints for SCD Type 2 master products, B2B partners, partner contracts,
and biller top-up confirmations, and exports Bronze lookup Parquet tables (`catalog_products`
and `partner_tiers`) directly to MinIO (`s3://telcopay-data-lake-raw/raw_parquet/`),
permanently eliminating the legacy Excel (`data/master/*.xlsx`) dependency.
"""

from __future__ import annotations

import io
import os
import time
import uuid
from decimal import Decimal
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from fastapi import FastAPI, Query
from sqlalchemy import text

from ledger.config import _require_or_local_default, get_engine

app = FastAPI(
    title="TelcoPay Enterprise Master Data & SCD2 Pricing Service",
    version="1.0.0",
    description="Source 2 REST API serving SCD Type 2 Products, B2B Partners, Contracts, and MinIO Parquet Lookups.",
)


def _get_s3_client():
    endpoint = os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL") or "http://127.0.0.1:9000"
    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )


def fetch_master_products(db_url: str | None = None, include_history: bool = True) -> list[dict[str, Any]]:
    """Queries SCD2 `master_products` from PostgreSQL."""
    engine = get_engine(db_url=db_url)
    where_clause = "" if include_history else "WHERE is_current = TRUE"
    sql = text(
        f"""
        SELECT
            product_record_id,
            sku_code,
            product_name,
            category,
            denom_idr::float8 AS denom_idr,
            hpp_biller::float8 AS hpp_biller,
            harga_jual::float8 AS harga_jual,
            biller_code,
            is_active,
            to_char(valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS valid_from,
            CASE WHEN valid_to IS NULL THEN NULL
                 ELSE to_char(valid_to AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
            END AS valid_to,
            is_current,
            version_num
        FROM public.master_products
        {where_clause}
        ORDER BY sku_code ASC, version_num ASC
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()
    return [dict(r) for r in rows]


def fetch_master_partners(db_url: str | None = None) -> list[dict[str, Any]]:
    """Queries `master_partners` joined with `master_pricing_tiers` from PostgreSQL."""
    engine = get_engine(db_url=db_url)
    sql = text(
        """
        SELECT
            p.partner_code,
            p.legacy_partner_id,
            p.partner_name,
            p.business_archetype,
            p.organization_code,
            p.assigned_tier,
            t.tier_name,
            t.business_line,
            t.tax_treatment,
            t.rebate_pct::float8 AS rebate_pct,
            t.discount_idr::float8 AS discount_idr,
            p.settlement_bank_code,
            p.region,
            p.is_active
        FROM public.master_partners p
        JOIN public.master_pricing_tiers t ON t.tier_code = p.assigned_tier
        ORDER BY p.organization_code ASC, p.partner_code ASC
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()
    return [dict(r) for r in rows]


def fetch_master_contracts(db_url: str | None = None, include_history: bool = True) -> list[dict[str, Any]]:
    """Queries SCD2 `master_partner_contracts` from PostgreSQL."""
    engine = get_engine(db_url=db_url)
    where_clause = "" if include_history else "WHERE c.is_current = TRUE"
    sql = text(
        f"""
        SELECT
            c.contract_record_id,
            c.contract_id,
            c.partner_code,
            p.partner_name,
            p.organization_code,
            c.partner_tier,
            t.business_line,
            t.tax_treatment,
            c.custom_rebate_pct::float8 AS custom_rebate_pct,
            to_char(c.valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS valid_from,
            CASE WHEN c.valid_to IS NULL THEN NULL
                 ELSE to_char(c.valid_to AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
            END AS valid_to,
            c.is_current,
            c.version_num
        FROM public.master_partner_contracts c
        JOIN public.master_partners p ON p.partner_code = c.partner_code
        JOIN public.master_pricing_tiers t ON t.tier_code = c.partner_tier
        {where_clause}
        ORDER BY c.partner_code ASC, c.version_num ASC
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()
    return [dict(r) for r in rows]


def export_lookups_to_minio(
    db_url: str | None = None,
    bucket_name: str | None = None,
) -> dict[str, Any]:
    """
    Exports `catalog_products` and `partner_tiers` Parquet files directly from PostgreSQL SCD2
    master tables into MinIO (`s3://telcopay-data-lake-raw/raw_parquet/` and `bronze/`).
    """
    bucket = bucket_name or os.getenv("GCS_BUCKET_NAME") or os.getenv("BUCKET_NAME", "telcopay-data-lake-raw")
    load_id = str(int(time.time()))

    products = fetch_master_products(db_url=db_url, include_history=False)
    partners = fetch_master_partners(db_url=db_url)

    catalog_rows = [
        {
            "product_code": p["sku_code"],
            "product_name": p["product_name"],
            "product_type": p["category"],
            "denom_idr": Decimal(str(p["denom_idr"])).quantize(Decimal("0.01")),
            "hpp_biller": Decimal(str(p["hpp_biller"])).quantize(Decimal("0.01")),
            "harga_jual": Decimal(str(p["harga_jual"])).quantize(Decimal("0.01")),
            "biller_code": p["biller_code"],
            "_dlt_load_id": load_id,
            "_dlt_id": str(uuid.uuid4()),
        }
        for p in products
    ]

    partner_tier_rows = [
        {
            "partner_code": pt["partner_code"],
            "legacy_partner_id": pt["legacy_partner_id"],
            "partner_name": pt["partner_name"],
            "organization_code": pt["organization_code"],
            "partner_tier": pt["assigned_tier"],
            "business_line": pt["business_line"],
            "tax_treatment": pt["tax_treatment"],
            "rebate_pct": Decimal(str(pt["rebate_pct"])).quantize(Decimal("0.0001")),
            "discount_idr": Decimal(str(pt["discount_idr"])).quantize(Decimal("0.01")),
            "settlement_bank_code": pt["settlement_bank_code"],
            "region": pt["region"],
            "_dlt_load_id": load_id,
            "_dlt_id": str(uuid.uuid4()),
        }
        for pt in partners
    ]

    uploaded_keys: list[str] = []
    try:
        s3 = _get_s3_client()
        endpoint = os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL") or ""
        try:
            s3.head_bucket(Bucket=bucket)
        except Exception:
            if "storage.googleapis.com" not in endpoint:
                s3.create_bucket(Bucket=bucket)

        for table_name, records in [
            ("catalog_products", catalog_rows),
            ("partner_tiers", partner_tier_rows),
        ]:
            arrow_tbl = pa.Table.from_pylist(records)
            buf = io.BytesIO()
            pq.write_table(arrow_tbl, buf, compression="snappy")
            pq_bytes = buf.getvalue()

            for key in [
                f"raw_parquet/{table_name}.parquet",
                f"bronze/{table_name}/{table_name}_latest.parquet",
            ]:
                s3.put_object(Bucket=bucket, Key=key, Body=pq_bytes)
                uploaded_keys.append(f"s3://{bucket}/{key}")
    except Exception as exc:
        return {
            "status": "local_only",
            "catalog_products_count": len(catalog_rows),
            "partner_tiers_count": len(partner_tier_rows),
            "uploaded_keys": uploaded_keys,
            "warning": str(exc),
        }

    return {
        "status": "ok",
        "catalog_products_count": len(catalog_rows),
        "partner_tiers_count": len(partner_tier_rows),
        "uploaded_keys": uploaded_keys,
    }


@app.get("/api/v1/health")
def health_check() -> dict[str, Any]:
    return {"status": "healthy", "service": "TelcoPay MasterDataService", "version": "1.0.0"}


@app.get("/api/v1/products")
def get_products(include_history: bool = Query(default=True)) -> dict[str, Any]:
    records = fetch_master_products(include_history=include_history)
    return {"count": len(records), "include_history": include_history, "records": records}


@app.get("/api/v1/partners")
def get_partners() -> dict[str, Any]:
    records = fetch_master_partners()
    return {"count": len(records), "records": records}


@app.get("/api/v1/contracts")
def get_contracts(include_history: bool = Query(default=True)) -> dict[str, Any]:
    records = fetch_master_contracts(include_history=include_history)
    return {"count": len(records), "include_history": include_history, "records": records}


@app.get("/api/v1/lookup-export")
def trigger_lookup_export() -> dict[str, Any]:
    return export_lookups_to_minio()

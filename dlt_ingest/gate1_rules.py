"""
dlt_ingest/gate1_rules.py
========================
TelcoPay Lakehouse - Centralized Gate-1 Structural Validation Rules.

Provides unified Gate-1 validation logic across:
  - Python In-Memory / In-Flight Inspector (`evaluate_gate1_row`)
  - ClickHouse Hot ODS Materialized View predicates (`get_gate1_sql_predicate`, `get_gate1_violation_predicate`)
  - Cross-layer parity with `dbt_telcopay/macros/gate1.sql`
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any


def evaluate_gate1_row(
    row: dict[str, Any], check_date: bool = True
) -> tuple[bool, list[str]]:
    """
    Evaluates a single transaction row against Gate-1 structural schema rules.

    Returns:
        (is_valid, failure_reasons)
    """
    reasons: list[str] = []

    tx_id = row.get("tx_id")
    if tx_id is None or not str(tx_id).strip():
        reasons.append("MISSING_TX_ID")

    amt = row.get("amount")
    if amt is None:
        reasons.append("NULL_AMOUNT")
    else:
        try:
            val_amt = Decimal(str(amt))
            if val_amt <= 0:
                reasons.append("NON_POSITIVE_AMOUNT")
        except Exception:
            reasons.append("NON_POSITIVE_AMOUNT")

    cprice = row.get("customer_price")
    if cprice is None:
        reasons.append("NULL_CUSTOMER_PRICE")
    else:
        try:
            val_cprice = Decimal(str(cprice))
            if val_cprice <= 0:
                reasons.append("NON_POSITIVE_CUSTOMER_PRICE")
        except Exception:
            reasons.append("NON_POSITIVE_CUSTOMER_PRICE")

    pcode = row.get("product_code")
    if pcode is None or not str(pcode).strip():
        reasons.append("MISSING_PRODUCT_CODE")

    org = row.get("organization_code")
    if org is None or not str(org).strip():
        reasons.append("MISSING_ORGANIZATION_CODE")

    sheet_status = row.get("source_sheet_status")
    if sheet_status is not None and str(sheet_status).strip() != "SUCCESS":
        reasons.append("SOURCE_SHEET_STATUS_FAILED")

    if check_date:
        tdate = str(row.get("transaction_date") or "").strip()
        if not tdate or tdate <= "1970-01-01":
            reasons.append("MALFORMED_TRANSACTION_DATE")

    return (len(reasons) == 0, reasons)


def get_gate1_sql_predicate(alias: str | None = None) -> str:
    """Returns ClickHouse SQL WHERE predicate for valid Gate-1 rows."""
    p = f"{alias}." if alias else ""
    return (
        f"{p}tx_id != '' "
        f"AND {p}amount > 0 "
        f"AND {p}customer_price > 0 "
        f"AND {p}product_code != '' "
        f"AND {p}organization_code != '' "
        f"AND {p}source_sheet_status = 'SUCCESS' "
        f"AND {p}transaction_date > toDate('1970-01-01')"
    )


def get_gate1_violation_predicate(alias: str | None = None) -> str:
    """Returns ClickHouse SQL WHERE predicate identifying Gate-1 violation rows."""
    p = f"{alias}." if alias else ""
    return (
        f"{p}tx_id = '' "
        f"OR {p}amount <= 0 "
        f"OR {p}customer_price <= 0 "
        f"OR {p}product_code = '' "
        f"OR {p}organization_code = '' "
        f"OR {p}source_sheet_status != 'SUCCESS' "
        f"OR {p}transaction_date <= toDate('1970-01-01')"
    )


def get_gate1_error_reasons_sql(alias: str | None = None) -> str:
    """Returns ClickHouse expression evaluating the Gate-1 error_reasons Array(String)."""
    p = f"{alias}." if alias else ""
    return (
        f"arrayFilter(x -> x != '', [\n"
        f"    if(trim({p}tx_id) = '', 'MISSING_TX_ID', ''),\n"
        f"    if({p}amount <= 0, 'NON_POSITIVE_AMOUNT', ''),\n"
        f"    if({p}customer_price <= 0, 'NON_POSITIVE_CUSTOMER_PRICE', ''),\n"
        f"    if({p}transaction_date <= toDate('1970-01-01'), 'MALFORMED_TRANSACTION_DATE', ''),\n"
        f"    if(trim({p}product_code) = '', 'MISSING_PRODUCT_CODE', ''),\n"
        f"    if(trim({p}organization_code) = '', 'MISSING_ORGANIZATION_CODE', ''),\n"
        f"    if({p}source_sheet_status != 'SUCCESS', 'SOURCE_SHEET_STATUS_FAILED', '')\n"
        f"])"
    )

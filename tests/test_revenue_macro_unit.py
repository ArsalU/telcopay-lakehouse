"""
tests/test_revenue_macro_unit.py

Unit tests for the revenue calculation logic defined in:
  dbt_telcopay/macros/calc_settlement_revenue.sql

These tests mirror the macro's multiIf() branches in Python to validate
business logic without requiring a live ClickHouse instance.

Mark: NOT integration - runs in CI unit-test job.
"""

from datetime import date as Date

SWITCHING_PASSTHROUGH_CODES = ["OM", "TL"]
SWITCHING_DEFAULT_FEE = 30.0
DEFAULT_PPN_RATE = 0.11
PPN_12_RATE = 0.12


def calc_settlement_rev_inppn_raw(
    type_mitra: str,
    type_bisnis: str,
    is_special_customer: bool,
    special_harga_jual: float,
    product_id: str,
    amount_map: float,
    transaction_count: float,
    total_gross_amount: float,
    total_customer_price: float,
) -> float:
    """Python mirror of calc_settlement_rev_inppn_raw() macro."""
    if is_special_customer and type_bisnis != "SWITCHING":
        return transaction_count * special_harga_jual
    if type_bisnis == "SWITCHING":
        if type_mitra == "SWITCHING":
            return transaction_count * SWITCHING_DEFAULT_FEE
        if product_id in SWITCHING_PASSTHROUGH_CODES:
            return total_gross_amount
        if amount_map > 0:
            return transaction_count * amount_map
        return total_gross_amount
    return total_customer_price


def calc_settlement_rev_exppn(
    rev_inppn: float,
    pajak: str,
    transaction_date: Date,
) -> float:
    """Python mirror of calc_settlement_rev_exppn() macro."""
    if pajak == "TK1":
        if transaction_date >= Date(2025, 1, 1):
            return round(rev_inppn / (1.0 + PPN_12_RATE))
        if transaction_date >= Date(2022, 4, 1):
            return round(rev_inppn / (1.0 + DEFAULT_PPN_RATE))
        return round(rev_inppn / 1.10)
    return rev_inppn


class TestRevInppnRaw:
    def test_special_customer_non_switching(self):
        """Branch 1: special customer + non-SWITCHING -> count * override price."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="REGULAR",
            type_bisnis="DATA",
            is_special_customer=True,
            special_harga_jual=30.0,
            product_id="D1",
            amount_map=0.0,
            transaction_count=10,
            total_gross_amount=500.0,
            total_customer_price=400.0,
        )
        assert result == 300.0

    def test_special_customer_is_ignored_when_switching(self):
        """Special customer flag does NOT apply when type_bisnis='SWITCHING'."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="SWITCHING",
            type_bisnis="SWITCHING",
            is_special_customer=True,
            special_harga_jual=30.0,
            product_id="OTHER",
            amount_map=0.0,
            transaction_count=5,
            total_gross_amount=999.0,
            total_customer_price=888.0,
        )
        assert result == 150.0

    def test_switching_type_mitra_switching(self):
        """Branch 2: SWITCHING + type_mitra='SWITCHING' -> count * default fee."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="SWITCHING",
            type_bisnis="SWITCHING",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="OTHER",
            amount_map=0.0,
            transaction_count=7,
            total_gross_amount=999.0,
            total_customer_price=888.0,
        )
        assert result == 7 * SWITCHING_DEFAULT_FEE

    def test_switching_passthrough_product_om(self):
        """Branch 3: SWITCHING + product_id='OM' -> total_gross_amount passthrough."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="OTHER",
            type_bisnis="SWITCHING",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="OM",
            amount_map=50.0,
            transaction_count=10,
            total_gross_amount=777.0,
            total_customer_price=888.0,
        )
        assert result == 777.0

    def test_switching_passthrough_product_tl(self):
        """Branch 3: SWITCHING + product_id='TL' -> total_gross_amount passthrough."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="OTHER",
            type_bisnis="SWITCHING",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="TL",
            amount_map=50.0,
            transaction_count=10,
            total_gross_amount=777.0,
            total_customer_price=888.0,
        )
        assert result == 777.0

    def test_switching_amount_map_positive(self):
        """Branch 4: SWITCHING + amount_map > 0 -> count * amount_map."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="OTHER",
            type_bisnis="SWITCHING",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="XYZ",
            amount_map=25.0,
            transaction_count=4,
            total_gross_amount=999.0,
            total_customer_price=888.0,
        )
        assert result == 100.0

    def test_switching_fallback_to_gross(self):
        """Branch 5: SWITCHING fallback -> total_gross_amount."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="OTHER",
            type_bisnis="SWITCHING",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="XYZ",
            amount_map=0.0,
            transaction_count=4,
            total_gross_amount=555.0,
            total_customer_price=888.0,
        )
        assert result == 555.0

    def test_default_branch_customer_price(self):
        """Branch 6: Default -> total_customer_price."""
        result = calc_settlement_rev_inppn_raw(
            type_mitra="REGULAR",
            type_bisnis="DATA",
            is_special_customer=False,
            special_harga_jual=0.0,
            product_id="D1",
            amount_map=0.0,
            transaction_count=3,
            total_gross_amount=100.0,
            total_customer_price=200.0,
        )
        assert result == 200.0


class TestRevExppn:
    def test_tk1_ppn_10pct_pre_2022(self):
        """TK1, pre-April 2022 -> divide by 1.10."""
        result = calc_settlement_rev_exppn(110.0, "TK1", Date(2021, 12, 31))
        assert result == round(110.0 / 1.10)

    def test_tk1_ppn_11pct_era(self):
        """TK1, April 2022 - Dec 2024 -> divide by 1.11."""
        result = calc_settlement_rev_exppn(111.0, "TK1", Date(2024, 6, 15))
        assert result == round(111.0 / 1.11)

    def test_tk1_ppn_12pct_era(self):
        """TK1, from Jan 2025 -> divide by 1.12."""
        result = calc_settlement_rev_exppn(112.0, "TK1", Date(2025, 3, 1))
        assert result == round(112.0 / 1.12)

    def test_non_tk1_passthrough(self):
        """Non-TK1 -> rev_exppn equals rev_inppn (no tax deduction)."""
        result = calc_settlement_rev_exppn(500.0, "NON_TK1", Date(2024, 6, 15))
        assert result == 500.0

    def test_revenue_non_negative(self):
        """Revenue must never be negative for any valid input combination."""
        cases = [
            (0.0, "TK1", Date(2024, 1, 1)),
            (0.0, "NON_TK1", Date(2024, 1, 1)),
            (1000.0, "TK1", Date(2020, 1, 1)),
        ]
        for rev_inppn, pajak, txn_date in cases:
            assert calc_settlement_rev_exppn(rev_inppn, pajak, txn_date) >= 0

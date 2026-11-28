"""
generator/src/profiler.py
=========================
Profiles and extracts coherent business tuples from ClickHouse `gold.dim_organization`
and `gold.dim_product`, with high-fidelity offline fallbacks to preserve relational
integrity across all TelcoPay non-IRL entities.
"""

from __future__ import annotations

import logging
import random

try:
    import clickhouse_connect
except ImportError:
    clickhouse_connect = None

from .config import GeneratorConfig

logger = logging.getLogger("generator.profiler")

DEFAULT_PARTNERS = [
    ("TELCOPAY", "PTR_ECOMM_01", "ShopAgora Marketplace", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_WALLET_02", "PocketPay E-Wallet", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_MART_07", "MiniMart Retail Mock", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_REMIT_03", "QuickSwitch Remit", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_SWITCH_08", "SwitchNet B2B Gateway", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_OTA_04", "SkyBook Travel OTA", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_COOP_05", "Koperasi Mitra Simulasi", "BILLER_CORETELCO"),
    ("TELCOPAY", "PTR_BRANCH_06", "TelcoPay Regional West", "BILLER_CORETELCO"),
    ("VOUCHERHUB", "VHR001", "VoucherKiosk 01 (Metro)", "BILLER_CORETELCO"),
    ("VOUCHERHUB", "VHR002", "VoucherKiosk 02 (Metro)", "BILLER_CORETELCO"),
    ("VOUCHERHUB", "VHR006", "VoucherKiosk 06 (Regional)", "BILLER_CORETELCO"),
    ("VOUCHERHUB", "VHR011", "VoucherKiosk 11 (Wholesale)", "BILLER_CORETELCO"),
]

DEFAULT_CUSTOMERS = [
    ("CUST-PTR_ECOMM_01", "ShopAgora Marketplace"),
    ("CUST-PTR_WALLET_02", "PocketPay E-Wallet"),
    ("CUST-PTR_MART_07", "MiniMart Retail Mock"),
    ("CUST-PTR_REMIT_03", "QuickSwitch Remit"),
    ("CUST-PTR_SWITCH_08", "SwitchNet B2B Gateway"),
    ("CUST-PTR_OTA_04", "SkyBook Travel OTA"),
    ("CUST-PTR_COOP_05", "Koperasi Mitra Simulasi"),
    ("CUST-PTR_BRANCH_06", "TelcoPay Regional West"),
]

DEFAULT_PRODUCTS = [
    ("TP-PULSA-5K", "PULSA", "CoreTelco Airtime 5K", 5000.0, 4850.0, 5150.0, 75.0),
    ("TP-PULSA-10K", "PULSA", "CoreTelco Airtime 10K", 10000.0, 9700.0, 10150.0, 112.5),
    ("TP-PULSA-25K", "PULSA", "CoreTelco Airtime 25K", 25000.0, 24250.0, 25100.0, 212.5),
    ("TP-PULSA-50K", "PULSA", "CoreTelco Airtime 50K", 50000.0, 48500.0, 50050.0, 387.5),
    ("TP-DATA-1GB", "DATA", "CoreTelco Data 1GB 7D", 15000.0, 13800.0, 14900.0, 275.0),
    ("TP-DATA-5GB", "DATA", "CoreTelco Data 5GB 30D", 45000.0, 41500.0, 44500.0, 750.0),
    ("TP-DATA-10GB", "DATA", "CoreTelco Data 10GB 30D", 75000.0, 69000.0, 74000.0, 1250.0),
    ("CW-PULSA-25K", "PULSA", "CellWave Airtime 25K", 25000.0, 24100.0, 25000.0, 225.0),
    ("TP-PULSA-100K", "PULSA", "CoreTelco Airtime 100K", 100000.0, 97000.0, 99900.0, 725.0),
    ("TP-DATA-25GB", "DATA", "CoreTelco Data 25GB 30D", 125000.0, 115000.0, 123500.0, 2125.0),
    ("CW-DATA-10GB", "DATA", "CellWave Data 10GB 30D", 70000.0, 64500.0, 69000.0, 1125.0),
    ("TP-DIGI-STREAM", "DIGITAL", "StreamMax Video Pass 30D", 49000.0, 44000.0, 48000.0, 1000.0),
    ("TP-DIGI-GAME", "DIGITAL", "GamePass Pro Voucher 7D", 30000.0, 27000.0, 29500.0, 625.0),
    ("TP-DATA-50GB", "DATA", "CoreTelco Data 50GB 30D", 200000.0, 184000.0, 197000.0, 3250.0),
    ("TP-ROAM-ASIA", "ROAMING", "CoreTelco RoamPass Asia 7D", 150000.0, 138000.0, 148000.0, 2500.0),
]


class DataProfiler:
    def __init__(self, config: GeneratorConfig):
        self.config = config
        self.partners = list(DEFAULT_PARTNERS)
        self.customers = list(DEFAULT_CUSTOMERS)
        self.products = list(DEFAULT_PRODUCTS)

    def extract_tuples(self) -> None:
        if not clickhouse_connect:
            logger.warning("clickhouse_connect not installed, utilizing default TelcoPay synthetic pool.")
            return

        try:
            client = clickhouse_connect.get_client(
                host=self.config.clickhouse_host,
                port=self.config.clickhouse_port,
                username=self.config.clickhouse_user,
                password=self.config.clickhouse_password,
                database=self.config.clickhouse_db,
                connect_timeout=3,
            )
            logger.info("Connected to ClickHouse gold dimensional tables. Extracting distributions...")

            partner_res = client.query(
                "SELECT organization_code, partner_id, partner_name, 'BILLER_CORETELCO' AS biller_id "
                "FROM gold.dim_organization "
                "LIMIT 50"
            ).result_rows
            if partner_res:
                self.partners = partner_res
                self.customers = [(row[1], row[2]) for row in partner_res]
                logger.info("Loaded %d live partner/organization records from gold.dim_organization.", len(partner_res))

            prod_res = client.query(
                "SELECT "
                "  product_code, "
                "  product_category, "
                "  product_name, "
                "  toFloat64(denom_idr) AS amount, "
                "  toFloat64(current_hpp_idr) AS hpp, "
                "  toFloat64(current_selling_price_idr) AS customer_price, "
                "  toFloat64(round((current_selling_price_idr - current_hpp_idr) * 0.20, 2)) AS mitra_fee "
                "FROM gold.dim_product "
                "LIMIT 100"
            ).result_rows
            if prod_res:
                self.products = prod_res
                logger.info("Loaded %d live product records from gold.dim_product.", len(prod_res))

        except Exception as e:
            logger.warning(
                "Could not query ClickHouse gold dimensions (%s). Utilizing default TelcoPay synthetic fallback pool.",
                e,
            )

    def _pareto_weights(self, n: int, alpha: float = 1.15) -> list[float]:
        return [1.0 / ((i + 1) ** alpha) for i in range(n)]

    def sample_partner(self) -> tuple:
        return random.choices(self.partners, weights=self._pareto_weights(len(self.partners)), k=1)[0]

    def sample_customer(self) -> tuple:
        return random.choices(self.customers, weights=self._pareto_weights(len(self.customers)), k=1)[0]

    def sample_product(self) -> tuple:
        return random.choices(self.products, weights=self._pareto_weights(len(self.products)), k=1)[0]

    load_profiles = extract_tuples

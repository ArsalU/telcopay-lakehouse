"""
telcopay_orchestration/utils/tolerances.py
=========================================
Shared financial and conservation tolerance constants.
Enforces Guardrail G-04 / Phase 2.8 invariance (<= 0.01 IDR).
"""

from decimal import Decimal

PARITY_TOLERANCE_IDR: Decimal = Decimal("0.01")
RECON_TOLERANCE_IDR: Decimal = Decimal("0.01")

__all__ = ["PARITY_TOLERANCE_IDR", "RECON_TOLERANCE_IDR"]

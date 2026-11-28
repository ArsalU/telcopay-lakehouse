"""
generator/corruptor/__init__.py
===============================
Independent fault corruption and ground truth catalog package.
Strictly decoupled from downstream pipeline internals.
"""

from .fault_catalog import FaultCatalog, FaultDefinition, load_fault_catalog

__all__ = ["FaultCatalog", "FaultDefinition", "load_fault_catalog"]

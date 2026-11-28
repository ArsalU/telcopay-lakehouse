"""
generator/corruptor/fault_catalog.py
====================================
Pre-registered fault catalog and definitions loaded directly from
expected_outcomes.yaml.

Decoupling Invariant:
Zero imports or string literals referencing downstream orchestration,
transformation layers, or dead-letter queue names.
"""

from __future__ import annotations

import pathlib
from dataclasses import dataclass
from typing import Any

import yaml


@dataclass(frozen=True)
class FaultDefinition:
    id: str
    level: str
    description: str
    target_sources: list[str]
    severity: str
    expected_outcome: str
    reason_code: str | None
    handling_layer: str


class FaultCatalog:
    def __init__(self, faults: dict[str, FaultDefinition], metadata: dict[str, Any] | None = None) -> None:
        self._faults = faults
        self._metadata = metadata or {}

    def get(self, fault_id: str) -> FaultDefinition | None:
        return self._faults.get(fault_id)

    def list_all(self) -> list[FaultDefinition]:
        return list(self._faults.values())

    def by_level(self, level: str) -> list[FaultDefinition]:
        return [f for f in self._faults.values() if f.level.upper() == level.upper()]

    def __len__(self) -> int:
        return len(self._faults)

    def __contains__(self, fault_id: str) -> bool:
        return fault_id in self._faults


def load_fault_catalog(config_path: str | pathlib.Path | None = None) -> FaultCatalog:
    if config_path is None:
        config_path = pathlib.Path(__file__).resolve().parent / "expected_outcomes.yaml"
    else:
        config_path = pathlib.Path(config_path)

    if not config_path.exists():
        raise FileNotFoundError(f"Fault catalog specification not found at {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}

    raw_faults = data.get("faults", {})
    parsed_faults: dict[str, FaultDefinition] = {}

    for fid, item in raw_faults.items():
        parsed_faults[fid] = FaultDefinition(
            id=item.get("id", fid),
            level=item.get("level", "UNKNOWN"),
            description=item.get("description", ""),
            target_sources=item.get("target_sources", []),
            severity=item.get("severity", ""),
            expected_outcome=item.get("expected_outcome", ""),
            reason_code=item.get("reason_code"),
            handling_layer=item.get("handling_layer", ""),
        )

    return FaultCatalog(faults=parsed_faults, metadata=data.get("metadata", {}))

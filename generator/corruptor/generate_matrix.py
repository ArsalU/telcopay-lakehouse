"""
generator/corruptor/generate_matrix.py
======================================
Automated generator for docs/dirt_matrix.md.
"""

from __future__ import annotations

import pathlib

from generator.corruptor.fault_catalog import load_fault_catalog


def generate_dirt_matrix(output_path: str | pathlib.Path = "docs/dirt_matrix.md") -> pathlib.Path:
    catalog = load_fault_catalog()
    out = pathlib.Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    lines = [
        "# TelcoPay Lakehouse - Comprehensive Fault Dirt Matrix",
        "",
        "> **Generated From**: `generator/corruptor/fault_catalog.py` & `generator/corruptor/expected_outcomes.yaml`  ",
        f"> **Total Registered Faults**: {len(catalog)} across 7 Architectural Levels  ",
        "> **Decoupling Status**: 100% Decoupled from Downstream Pipeline Orchestration  ",
        "",
        "---",
        "",
        "| Fault ID | Level | Target Sources | Severity | Expected Outcome | Reason Code | Handling Layer |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
    ]

    for f in catalog.list_all():
        srcs = ", ".join(f.target_sources)
        reason = f.reason_code or "N/A"
        sev = f.severity.split(":")[0] if ":" in f.severity else f.severity
        lines.append(
            f"| `{f.id}` | {f.level} | {srcs} | {sev} | `{f.expected_outcome}` | `{reason}` | {f.handling_layer} |"
        )

    lines.append("")
    out.write_text("\n".join(lines), encoding="utf-8")
    return out


if __name__ == "__main__":
    p = generate_dirt_matrix()
    print(f"Generated dirt matrix at {p}")

"""
scripts/verify_anonymization.py
===============================
TelcoPay Lakehouse - Gate 0 UTF-8 & Mojibake Encoding Scanner.

Scans text files across the repository for:
  1. Invalid UTF-8 byte sequences (`UnicodeDecodeError`).
  2. Corrupted Windows-1252 / UTF-8 Mojibake character sequences.

Exits with status code 0 if clean, or 1 if any violations are detected.
"""

from __future__ import annotations

import pathlib
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# Construct Mojibake sequences via Unicode escapes so this script does not contain literal Mojibake
MOJIBAKE_SEQUENCES: list[str] = [
    "\u00e2\u20ac\u201d",  # â€”
    "\u00e2\u20ac\u201c",  # â€“
    "\u00e2\u2020\u2019",  # â†’
    "\u00c3\u00a2\u201a\u00ac",  # Ã¢â‚¬
    "\u00c3\u2014",        # Ã—
    "\u00e2\u201d\u20ac",  # â”€
    "\u00f0\u0178",        # ðŸ
]

EXCLUDED_DIRS: set[str] = {
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    "graphify-out",
    ".system_generated",
    "target",
    "dbt_packages",
    "logs",
    "private_docs",
}

TEXT_EXTENSIONS: set[str] = {
    ".py",
    ".sql",
    ".md",
    ".yml",
    ".yaml",
    ".toml",
    ".json",
    ".csv",
    ".xml",
    ".sh",
    ".tf",
    ".tfvars",
    ".template",
    ".example",
    ".service",
    ".timer",
    ".cursorrules",
}

TEXT_FILENAMES: set[str] = {
    "Dockerfile",
    "Dockerfile.dagster",
    "Makefile",
    "LICENSE",
    ".gitignore",
    ".cursorrules",
    ".env.example",
}


def should_scan(path: pathlib.Path) -> bool:
    rel_parts = path.relative_to(REPO_ROOT).parts
    if any(part in EXCLUDED_DIRS for part in rel_parts):
        return False
    if path.resolve() == pathlib.Path(__file__).resolve():
        return False
    if path.name in TEXT_FILENAMES or path.suffix.lower() in TEXT_EXTENSIONS:
        return True
    return False


def scan_repository() -> list[str]:
    mojibake_hits: list[str] = []

    for path in sorted(REPO_ROOT.rglob("*")):
        if not path.is_file() or not should_scan(path):
            continue

        rel_path = path.relative_to(REPO_ROOT).as_posix()
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            mojibake_hits.append(f"{rel_path}: Non-UTF-8 file encoding detected")
            continue

        for line_no, line in enumerate(content.splitlines(), start=1):
            for seq in MOJIBAKE_SEQUENCES:
                if seq in line:
                    mojibake_hits.append(f"{rel_path}:{line_no} -> mojibake '{seq}': {line.strip()[:120]}")

    return mojibake_hits


def main() -> int:
    mojibake_hits = scan_repository()

    if not mojibake_hits:
        print("[PASS] Gate 0 UTF-8 & Encoding Verification: 0 UTF-8 Mojibake sequences.")
        return 0

    print(f"[FAIL] Detected {len(mojibake_hits)} UTF-8 Mojibake / encoding violation(s):")
    for hit in mojibake_hits[:50]:
        print(f"  - {hit}")

    return 1


if __name__ == "__main__":
    sys.exit(main())

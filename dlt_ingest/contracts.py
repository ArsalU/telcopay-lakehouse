"""
dlt_ingest/contracts.py
=======================
TelcoPay Lakehouse - Boundary Data Contracts & Locale Parser.

Implements declarative schema contracts using Pydantic v2:
  - File-level transport validations (encoding, delimiter, strict header order, trailer).
  - Schema drift tracking (additive columns recorded as notes in manifest).
  - Row-level contract enforcement with deterministic reason codes (`CONTRACT_<FIELD>_<RULE>`).
  - Strict locale parsing: Indonesian BNV (comma decimal, period thousand) vs English FCSB (period decimal, comma thousand).
  - Automatic injection of 5 lineage columns (_source_file, _source_row, _file_sha256, _ingested_at, _source_version).
"""

from __future__ import annotations

import codecs
import csv
import datetime
import json
import logging
import pathlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

import yaml
from pydantic import BaseModel, Field

from dlt_ingest.manifest import compute_file_sha256

logger = logging.getLogger("telcopay.contracts")

CONTRACTS_DIR = pathlib.Path(__file__).resolve().parent.parent / "contracts"


class FieldContract(BaseModel):
    name: str
    type: str  # 'string', 'decimal', 'date', 'datetime', 'integer'
    required: bool = True
    nullable: bool = False
    enum: list[str] | None = None
    min_value: float | None = None
    max_value: float | None = None
    regex: str | None = None
    decimal_sep: str | None = None
    thousands_sep: str | None = None
    date_format: str | None = None
    alternate_date_formats: list[str] | None = None
    timezone: str | None = None


class FileSettings(BaseModel):
    encoding: str = "utf-8"
    allow_bom: bool = True
    delimiter: str = ","
    strict_column_order: bool = False
    allow_restatement: bool = False
    trailer_required: bool = False
    trailer_pattern: str | None = None


class SourceContract(BaseModel):
    version: str = "1.0"
    source_id: str
    source_name: str
    file: FileSettings = Field(default_factory=FileSettings)
    fields: list[FieldContract] = Field(default_factory=list)

    @property
    def field_map(self) -> dict[str, FieldContract]:
        return {f.name: f for f in self.fields}

    @property
    def required_field_names(self) -> list[str]:
        return [f.name for f in self.fields if f.required]


@dataclass
class ParseResult:
    is_valid: bool
    rejection_reason: str | None
    valid_rows: list[dict[str, Any]]
    quarantined_rows: list[dict[str, Any]]
    additive_columns: list[str] = field(default_factory=list)
    drift_note: str | None = None
    row_count: int = 0
    trailer_count: int | None = None
    file_sha256: str = ""
    file_date: str = ""
    healed_count: int = 0


_LOADED_CONTRACTS: dict[str, SourceContract] = {}


def load_contract(source_or_path: str | pathlib.Path) -> SourceContract:
    """Loads and caches a SourceContract from YAML specification."""
    key = str(source_or_path)
    if key in _LOADED_CONTRACTS:
        return _LOADED_CONTRACTS[key]

    path = pathlib.Path(source_or_path)
    if not path.exists():
        candidate = CONTRACTS_DIR / f"{source_or_path}.v1.yaml"
        if candidate.exists():
            path = candidate
        else:
            candidate2 = CONTRACTS_DIR / f"{source_or_path}.yaml"
            if candidate2.exists():
                path = candidate2
            else:
                raise FileNotFoundError(f"Contract specification file not found for: {source_or_path}")

    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    contract = SourceContract(**data)
    _LOADED_CONTRACTS[key] = contract
    return contract


_ID_CURRENCY_RE = re.compile(r"^[+-]?(?:\d{1,3}(?:\.\d{3})+|\d+)(?:,\d{1,2})?$")
_EN_CURRENCY_RE = re.compile(r"^[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?$")


def parse_indonesian_amount(raw_val: str) -> Decimal:
    """
    Parses Indonesian currency representation '15.000.000,00' or '-15.000.000,00'.
    Strict rule: rejects dot as decimal, comma as thousand, or mixed malformed separators.
    """
    cleaned = raw_val.strip()
    if not cleaned:
        raise ValueError("empty amount")

    # If it has '.' followed by 1-2 digits at end -> English period decimal leak!
    if re.search(r"\.\d{1,2}$", cleaned):
        raise ValueError("Indonesian currency expects comma decimal separator, found English period decimal")

    # Check for English thousand commas e.g. '15,000,000' or '15,000'
    if re.search(r"\d+,\d{3}", cleaned):
        raise ValueError("Indonesian currency expects period thousand separator, found comma")

    if not re.fullmatch(r"[+-]?[0-9.,]+", cleaned):
        raise ValueError(f"Invalid numeric string: {raw_val}")

    if not _ID_CURRENCY_RE.fullmatch(cleaned):
        raise ValueError(f"Indonesian currency separator invalid: {raw_val}")

    # Standard Indonesian: '.' for thousands, ',' for decimal
    standardized = cleaned.replace(".", "").replace(",", ".")
    try:
        return Decimal(standardized)
    except InvalidOperation as e:
        raise ValueError(f"Invalid numeric string: {raw_val}") from e


def parse_english_amount(raw_val: str) -> Decimal:
    """
    Parses English currency representation '15,000,000.00' or '15000000.00'.
    Strict rule: rejects comma as decimal, or Indonesian period thousand separator.
    """
    cleaned = raw_val.strip()
    if not cleaned:
        raise ValueError("empty amount")

    # If it has ',' followed by 1-2 digits at end -> Indonesian comma decimal leak!
    if re.search(r",\d{1,2}$", cleaned):
        raise ValueError("English currency expects period decimal separator, found Indonesian comma decimal")

    # Check for Indonesian thousand dots e.g. '15.000.000' or '15.000' or '15.000,00'
    if re.fullmatch(r"[+-]?\d{1,3}(?:\.\d{3})+(?:,\d{1,2})?", cleaned):
        raise ValueError("English currency expects comma thousand separator, found Indonesian period")

    if not re.fullmatch(r"[+-]?[0-9.,]+", cleaned):
        raise ValueError(f"Invalid numeric string: {raw_val}")

    if not _EN_CURRENCY_RE.fullmatch(cleaned):
        raise ValueError(f"English currency separator invalid: {raw_val}")

    standardized = cleaned.replace(",", "")
    try:
        return Decimal(standardized)
    except InvalidOperation as e:
        raise ValueError(f"Invalid numeric string: {raw_val}") from e


def parse_date_with_formats(val_str: str, primary_format: str, alternate_formats: list[str] | None = None) -> datetime.date:
    """Tries parsing a date string using primary format and alternate formats."""
    formats = [primary_format] + (alternate_formats or [])
    cleaned = val_str.strip()
    for fmt in formats:
        try:
            return datetime.datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Date string '{cleaned}' does not match expected format {primary_format}")


def _parse_datetime_with_heal(
    val_str: str,
    primary_format: str,
    alternate_formats: list[str] | None = None,
) -> tuple[datetime.datetime, bool]:
    """Parses datetime and returns (naive_utc_datetime, was_healed_from_offset)."""
    formats = [primary_format] + (alternate_formats or [])
    cleaned = val_str.strip()
    for fmt in formats:
        try:
            dt = datetime.datetime.strptime(cleaned, fmt)
            if dt.tzinfo is not None:
                return dt.astimezone(datetime.UTC).replace(tzinfo=None), True
            return dt, False
        except ValueError:
            continue

    # ISO-8601 offset normalization (+07:00, -05:00, Z) -> UTC naive
    if "T" in cleaned or cleaned.endswith("Z") or re.search(r"[+-]\d{2}:\d{2}$", cleaned):
        try:
            iso_dt = datetime.datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
            if iso_dt.tzinfo is not None:
                return iso_dt.astimezone(datetime.UTC).replace(tzinfo=None), True
            return iso_dt, True
        except ValueError:
            pass

    raise ValueError(f"DateTime string '{cleaned}' does not match expected format {primary_format}")


def parse_datetime_with_formats(val_str: str, primary_format: str, alternate_formats: list[str] | None = None) -> datetime.datetime:
    """Tries parsing a datetime string using primary/alternate formats or ISO-8601 UTC offset normalization."""
    dt, _ = _parse_datetime_with_heal(val_str, primary_format, alternate_formats)
    return dt


class _ContractStreamError(Exception):
    """Internal control-flow signal for file-level BOM, encoding, or read failures."""

    def __init__(self, rejection_reason: str) -> None:
        super().__init__(rejection_reason)
        self.rejection_reason = rejection_reason


def _iter_contract_data_lines(
    path: pathlib.Path,
    contract: SourceContract,
    trailer_regex: re.Pattern[str],
    state: dict[str, Any],
) -> Iterator[str]:
    """Stream non-empty, non-comment CSV lines in 1 MiB binary chunks without buffering the file."""
    try:
        fh = path.open("rb")
    except Exception as exc:
        raise _ContractStreamError(f"read_error:{exc}") from exc

    decoder = codecs.getincrementaldecoder(contract.file.encoding)(errors="strict")
    has_crlf = False
    has_bare_lf = False
    has_bare_cr = False
    checked_bom = False
    pending = ""

    def _process_segment(seg: str, flush: bool = False) -> Iterator[str]:
        nonlocal has_crlf, has_bare_lf, has_bare_cr, pending
        buf = pending + seg
        if not flush and buf.endswith("\r"):
            pending = "\r"
            buf = buf[:-1]
        else:
            pending = ""

        if "\r\n" in buf:
            has_crlf = True
        without_crlf = buf.replace("\r\n", "")
        if "\n" in without_crlf:
            has_bare_lf = True
        if "\r" in without_crlf:
            has_bare_cr = True
        if (has_crlf and has_bare_lf) or has_bare_cr:
            state["mixed_line_endings"] = True

        normalized = buf.replace("\r\n", "\n").replace("\r", "\n")
        if flush:
            parts = normalized.split("\n")
        else:
            last_nl = normalized.rfind("\n")
            if last_nl == -1:
                pending = normalized + pending
                return
            pending = normalized[last_nl + 1 :] + pending
            parts = normalized[:last_nl].split("\n")

        for line in parts:
            stripped = line.strip()
            if not stripped:
                continue
            trailer_match = trailer_regex.match(stripped)
            if trailer_match:
                state["trailer_count"] = int(trailer_match.group(1))
            elif not stripped.startswith("#"):
                yield line

    with fh:
        while True:
            try:
                raw_chunk = fh.read(1048576)
            except Exception as exc:
                raise _ContractStreamError(f"read_error:{exc}") from exc

            if not checked_bom:
                checked_bom = True
                if raw_chunk.startswith(b"\xef\xbb\xbf"):
                    if not contract.file.allow_bom:
                        raise _ContractStreamError("UTF-8 BOM header forbidden by contract")
                    state["healed_count"] += 1
                    raw_chunk = raw_chunk[3:]

            if not raw_chunk:
                try:
                    tail = decoder.decode(b"", final=True)
                except UnicodeDecodeError as exc:
                    raise _ContractStreamError(f"undecodable_bytes_for_encoding_{contract.file.encoding}:{exc}") from exc
                yield from _process_segment(tail, flush=True)
                break

            try:
                text_chunk = decoder.decode(raw_chunk, final=False)
            except UnicodeDecodeError as exc:
                raise _ContractStreamError(f"undecodable_bytes_for_encoding_{contract.file.encoding}:{exc}") from exc
            yield from _process_segment(text_chunk, flush=False)


def _iter_contract_events(
    path: pathlib.Path,
    contract: SourceContract,
    source_version: int = 0,
) -> Iterator[tuple[str, Any]]:
    """Stream parsed valid rows and emit a final ('result', ParseResult) summary without retaining all rows."""
    file_sha = compute_file_sha256(path)
    now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    trailer_regex = (
        re.compile(contract.file.trailer_pattern)
        if contract.file.trailer_pattern
        else re.compile(r"^#\s*TRAILER\|ROW_COUNT=(\d+)")
    )
    stream_state: dict[str, Any] = {
        "trailer_count": None,
        "healed_count": 0,
        "mixed_line_endings": False,
    }
    line_iter = _iter_contract_data_lines(path, contract, trailer_regex, stream_state)

    try:
        header_line = next(line_iter, None)
    except _ContractStreamError as exc:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=exc.rejection_reason,
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return

    if header_line is None:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason="empty_file_no_headers",
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return

    expected_delimiter = contract.file.delimiter
    if expected_delimiter == ";" and ";" not in header_line and "," in header_line:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason="delimiter_mismatch_expected_semicolon_found_comma",
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return
    if expected_delimiter == "," and "," not in header_line and ";" in header_line:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason="delimiter_mismatch_expected_comma_found_semicolon",
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return

    def _chained_lines() -> Iterator[str]:
        yield header_line
        yield from line_iter

    reader = csv.reader(_chained_lines(), delimiter=expected_delimiter)
    try:
        headers_raw = next(reader, None)
    except _ContractStreamError as exc:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=exc.rejection_reason,
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return
    except Exception as exc:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=f"csv_parse_error:{exc}",
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return

    if headers_raw is None:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason="empty_file_after_csv_parsing",
                valid_rows=[],
                quarantined_rows=[],
                file_sha256=file_sha,
            ),
        )
        return

    headers = [h.strip() for h in headers_raw]
    contract_fields = contract.fields
    contract_field_names = [f.name for f in contract_fields]
    required_names = contract.required_field_names

    missing_required = [req for req in required_names if req not in headers]
    if missing_required:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=f"CONTRACT_REQUIRED_COLUMN_MISSING:missing_required_columns:{missing_required}",
                valid_rows=[],
                quarantined_rows=[],
                trailer_count=stream_state["trailer_count"],
                file_sha256=file_sha,
                healed_count=stream_state["healed_count"],
            ),
        )
        return

    if contract.file.strict_column_order:
        for idx, exp_name in enumerate(contract_field_names):
            if idx >= len(headers) or headers[idx] != exp_name:
                yield (
                    "result",
                    ParseResult(
                        is_valid=False,
                        rejection_reason=f"CONTRACT_COLUMN_ORDER_MISMATCH:strict_column_order_violation_at_index_{idx}:expected_{exp_name}_got_{headers[idx] if idx < len(headers) else 'EOF'}",
                        valid_rows=[],
                        quarantined_rows=[],
                        trailer_count=stream_state["trailer_count"],
                        file_sha256=file_sha,
                        healed_count=stream_state["healed_count"],
                    ),
                )
                return

    additive_columns = [h for h in headers if h not in contract_field_names]
    cols_str = ",".join(additive_columns)
    drift_note = (
        f"SCHEMA_DRIFT_ADDITIVE_COLUMN:schema_drift_additive_columns:{cols_str} (additive_columns_detected:{cols_str})"
        if additive_columns
        else None
    )

    _code_fields = {
        "tx_id",
        "sku_code",
        "reseller_id",
        "biller_code",
        "product_code",
        "organization_code",
        "product_category",
        "voucher_serial",
        "reference_no",
        "Reference_No",
        "Account_No",
    }

    quarantined_rows: list[dict[str, Any]] = []
    field_map = contract.field_map
    first_date_val = ""
    actual_row_count = 0
    healed_count = int(stream_state["healed_count"])

    try:
        for line_idx, row_values in enumerate(reader, start=2):
            actual_row_count += 1
            if [v.strip() for v in row_values] == headers:
                quarantined_rows.append(
                    {
                        "raw_line": expected_delimiter.join(row_values),
                        "failure_reason": "CONTRACT_HEADER_REPEATED_MIDFILE",
                        "_quarantine_reason": "CONTRACT_HEADER_REPEATED_MIDFILE",
                        "failure_reasons": json.dumps(["CONTRACT_HEADER_REPEATED_MIDFILE"]),
                        "_source_file": path.name,
                        "_source_row": line_idx,
                        "_file_sha256": file_sha,
                        "_ingested_at": now_iso,
                        "_source_version": source_version,
                    }
                )
                continue

            if len(row_values) < len(headers):
                yield (
                    "result",
                    ParseResult(
                        is_valid=False,
                        rejection_reason=f"CONTRACT_FILE_TRUNCATED_OR_TRAILER_MISMATCH:row_{line_idx}_has_{len(row_values)}_cols_expected_{len(headers)}",
                        valid_rows=[],
                        quarantined_rows=[],
                        row_count=actual_row_count,
                        trailer_count=stream_state["trailer_count"],
                        file_sha256=file_sha,
                        healed_count=healed_count + (1 if stream_state["mixed_line_endings"] else 0),
                    ),
                )
                return

            raw_untrimmed_dict = {headers[i]: (row_values[i] if i < len(row_values) else "") for i in range(len(headers))}
            row_dict = {k: v.strip() for k, v in raw_untrimmed_dict.items()}
            parsed_row: dict[str, Any] = {}
            row_errors: list[str] = []

            for f_name, f_spec in field_map.items():
                raw_untrimmed = raw_untrimmed_dict.get(f_name, "")
                raw_val = row_dict.get(f_name, "")
                if raw_untrimmed and raw_untrimmed != raw_val:
                    healed_count += 1

                if not raw_val:
                    if not f_spec.nullable:
                        row_errors.append(f"CONTRACT_{f_name.upper()}_REQUIRED_FIELD_NULL")
                        row_errors.append(f"CONTRACT_{f_name.upper()}_REQUIRED_NULL")
                        row_errors.append("CONTRACT_REQUIRED_FIELD_NULL")
                        parsed_row[f_name] = None
                        continue
                    else:
                        parsed_row[f_name] = None
                        continue

                if f_spec.enum:
                    enum_match = next((e for e in f_spec.enum if e.upper() == raw_val.upper()), None)
                    if enum_match is not None:
                        if raw_val != enum_match:
                            raw_val = enum_match
                            healed_count += 1
                    else:
                        row_errors.append(f"CONTRACT_{f_name.upper()}_ENUM_VIOLATION")
                        row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_ENUM")
                        row_errors.append("CONTRACT_STATUS_INVALID_ENUM")
                elif f_name in _code_fields and f_spec.type == "string":
                    upper_val = raw_val.upper()
                    if upper_val != raw_val:
                        raw_val = upper_val
                        healed_count += 1

                if f_spec.regex and not re.match(f_spec.regex, raw_val):
                    row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_REGEX")
                    row_errors.append(f"CONTRACT_{f_name.upper()}_REGEX_VIOLATION")

                if f_spec.type == "decimal":
                    try:
                        if f_spec.decimal_sep == ",":
                            amt = parse_indonesian_amount(raw_val)
                        else:
                            amt = parse_english_amount(raw_val)

                        if f_spec.min_value is not None and amt < Decimal(str(f_spec.min_value)):
                            row_errors.append(f"CONTRACT_{f_name.upper()}_MIN_VALUE_VIOLATION")
                            row_errors.append(f"CONTRACT_{f_name.upper()}_NON_POSITIVE")
                            row_errors.append("CONTRACT_AMOUNT_NON_POSITIVE")
                        if f_spec.max_value is not None and amt > Decimal(str(f_spec.max_value)):
                            row_errors.append(f"CONTRACT_{f_name.upper()}_MAX_VALUE_VIOLATION")
                            row_errors.append(f"CONTRACT_{f_name.upper()}_OUT_OF_RANGE")
                            row_errors.append("CONTRACT_AMOUNT_OUT_OF_RANGE")

                        parsed_row[f_name] = amt.quantize(Decimal("0.01"))
                    except ValueError as err:
                        err_msg = str(err)
                        if "separator" in err_msg or "expects" in err_msg or "format" in err_msg:
                            row_errors.append(f"CONTRACT_{f_name.upper()}_LOCALE_MISMATCH")
                            row_errors.append("CONTRACT_AMOUNT_LOCALE_MISMATCH")
                        else:
                            row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_TYPE")
                            row_errors.append("CONTRACT_AMOUNT_INVALID_TYPE")
                        parsed_row[f_name] = None

                elif f_spec.type == "date":
                    try:
                        d_obj = parse_date_with_formats(
                            raw_val,
                            f_spec.date_format or "%Y-%m-%d",
                            f_spec.alternate_date_formats,
                        )
                        parsed_row[f_name] = d_obj.isoformat()
                        if not first_date_val:
                            first_date_val = d_obj.isoformat()
                    except ValueError:
                        row_errors.append(f"CONTRACT_{f_name.upper()}_FORMAT_INVALID")
                        row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_FORMAT")
                        row_errors.append("CONTRACT_DATE_INVALID_FORMAT")
                        parsed_row[f_name] = None

                elif f_spec.type == "datetime":
                    try:
                        dt_obj, ts_healed = _parse_datetime_with_heal(
                            raw_val,
                            f_spec.date_format or "%Y-%m-%d %H:%M:%S",
                            f_spec.alternate_date_formats,
                        )
                        if ts_healed:
                            healed_count += 1
                        parsed_row[f_name] = dt_obj.strftime("%Y-%m-%d %H:%M:%S")
                        if not first_date_val:
                            first_date_val = dt_obj.date().isoformat()
                    except ValueError:
                        row_errors.append(f"CONTRACT_{f_name.upper()}_FORMAT_INVALID")
                        row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_FORMAT")
                        row_errors.append("CONTRACT_DATE_INVALID_FORMAT")
                        parsed_row[f_name] = None

                elif f_spec.type == "integer":
                    try:
                        parsed_row[f_name] = int(raw_val)
                    except ValueError:
                        row_errors.append(f"CONTRACT_{f_name.upper()}_INVALID_INTEGER")
                        parsed_row[f_name] = None
                else:
                    parsed_row[f_name] = raw_val

            parsed_row["_source_file"] = path.name
            parsed_row["_source_row"] = line_idx
            parsed_row["_file_sha256"] = file_sha
            parsed_row["_ingested_at"] = now_iso
            parsed_row["_source_version"] = source_version

            if row_errors:
                parsed_row["_quarantine_reason"] = ",".join(row_errors)
                parsed_row["failure_reason"] = row_errors[0]
                parsed_row["failure_reasons"] = json.dumps(row_errors)
                quarantined_rows.append(parsed_row)
            else:
                yield ("row", parsed_row)
    except _ContractStreamError as exc:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=exc.rejection_reason,
                valid_rows=[],
                quarantined_rows=[],
                row_count=actual_row_count,
                trailer_count=stream_state["trailer_count"],
                file_sha256=file_sha,
                healed_count=healed_count,
            ),
        )
        return

    if stream_state["mixed_line_endings"]:
        healed_count += 1
    trailer_count = stream_state["trailer_count"]

    if contract.file.trailer_required and trailer_count is None:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason="CONTRACT_FILE_TRUNCATED_OR_TRAILER_MISMATCH:missing_required_trailer",
                valid_rows=[],
                quarantined_rows=[],
                row_count=actual_row_count,
                trailer_count=None,
                file_sha256=file_sha,
                healed_count=healed_count,
            ),
        )
        return

    if trailer_count is not None and trailer_count != actual_row_count:
        yield (
            "result",
            ParseResult(
                is_valid=False,
                rejection_reason=f"CONTRACT_FILE_TRUNCATED_OR_TRAILER_MISMATCH:trailer_count_mismatch:trailer={trailer_count}_vs_rows={actual_row_count}",
                valid_rows=[],
                quarantined_rows=[],
                row_count=actual_row_count,
                trailer_count=trailer_count,
                file_sha256=file_sha,
                healed_count=healed_count,
            ),
        )
        return

    yield (
        "result",
        ParseResult(
            is_valid=True,
            rejection_reason=None,
            valid_rows=[],
            quarantined_rows=quarantined_rows,
            additive_columns=additive_columns,
            drift_note=drift_note,
            row_count=actual_row_count,
            trailer_count=trailer_count,
            file_sha256=file_sha,
            file_date=first_date_val,
            healed_count=healed_count,
        ),
    )


def parse_and_validate_file(
    file_path: pathlib.Path | str,
    contract: SourceContract | str,
    source_version: int = 0,
    *,
    collect_valid: bool = True,
) -> ParseResult:
    """
    Parses and validates a CSV drop according to its boundary data contract.
    Set `collect_valid=False` to stream-validate large files with O(1) memory footprint.
    """
    path = pathlib.Path(file_path)
    if isinstance(contract, str):
        contract = load_contract(contract)

    valid_rows: list[dict[str, Any]] = []
    final_res: ParseResult | None = None
    for kind, payload in _iter_contract_events(path, contract, source_version=source_version):
        if kind == "row":
            if collect_valid:
                valid_rows.append(payload)
        else:
            final_res = payload

    assert final_res is not None
    if final_res.is_valid and collect_valid:
        final_res.valid_rows = valid_rows
    return final_res


def iter_contract_valid_rows(
    file_path: pathlib.Path | str,
    contract: SourceContract | str,
    source_version: int = 0,
    default_record_revision: bool = False,
) -> Iterator[dict[str, Any]]:
    """Lazily yield validated CSV rows in bounded memory without materializing a full list."""
    path = pathlib.Path(file_path)
    if isinstance(contract, str):
        contract = load_contract(contract)

    for kind, payload in _iter_contract_events(path, contract, source_version=source_version):
        if kind == "row":
            if default_record_revision:
                payload.setdefault("record_revision", 0)
            yield payload
        elif not payload.is_valid:
            raise RuntimeError(f"Contract stream failed for {path.name}: {payload.rejection_reason}")


# ==============================================================================
# Domain-Specific Ingestion Parsers for Sources 3, 4, 5
# ==============================================================================


def parse_biller_settlement_csv_drop(file_path: pathlib.Path | str) -> ParseResult:
    """Parses CoreTelco Carrier semicolon settlement CSV drop."""
    contract = load_contract("biller_coretelco")
    return parse_and_validate_file(file_path, contract)


def parse_bnv_bank_csv_drop(file_path: pathlib.Path | str) -> ParseResult:
    """Parses Bank Nusantara Virtual (BNV) Indonesian corporate CSV drop into canonical mutations."""
    contract = load_contract("bank_bnv")
    res = parse_and_validate_file(file_path, contract)
    if not res.is_valid:
        return res

    path = pathlib.Path(file_path)
    compact_date = path.stem.replace("bnv_", "").replace("bnv_statement_", "").replace("-", "")

    normalized_valid: list[dict[str, Any]] = []
    for idx, r in enumerate(res.valid_rows, start=1):
        direction = str(r["Tipe"]).upper()
        desc = str(r["Keterangan"])
        ref_no = desc.split("REF ")[-1] if "REF " in desc else f"BNV-REF-{idx:04d}"
        category = "PARTNER_TOPUP" if direction == "CR" else "BILLER_REPLENISH"
        parts = desc.split()
        counterparty = parts[3] if len(parts) > 3 else "UNKNOWN"

        normalized_valid.append(
            {
                "mutation_id": f"BNV-{direction}-{compact_date}-{idx:04d}",
                "settlement_date": r["Tanggal Transaksi"],
                "bank_code": "BNV",
                "account_no": "BNV-8801928374",
                "reference_no": ref_no,
                "description": desc,
                "direction": direction,
                "mutation_category": category,
                "counterparty_code": counterparty,
                "raw_amount_str": str(r["Jumlah"]),
                "amount_idr": r["Jumlah"],
                "running_balance_idr": r["Saldo"],
                "_source_file": r["_source_file"],
                "_source_row": r["_source_row"],
                "_file_sha256": r["_file_sha256"],
                "_ingested_at": r["_ingested_at"],
                "_source_version": r["_source_version"],
            }
        )

    res.valid_rows = normalized_valid
    return res


def parse_fcsb_bank_csv_drop(file_path: pathlib.Path | str) -> ParseResult:
    """Parses First Commercial Settlement Bank (FCSB) English MCM CSV drop into canonical mutations."""
    contract = load_contract("bank_fcsb")
    res = parse_and_validate_file(file_path, contract)
    if not res.is_valid:
        return res

    path = pathlib.Path(file_path)
    compact_date = path.stem.replace("fcsb_", "").replace("fcsb_mcm_", "").replace("-", "")

    normalized_valid: list[dict[str, Any]] = []
    for idx, r in enumerate(res.valid_rows, start=1):
        cr = Decimal(str(r.get("Credit_Amount") or 0))
        db = Decimal(str(r.get("Debit_Amount") or 0))
        direction = "CR" if cr > 0 else "DB"
        amt = cr if cr > 0 else db
        desc = str(r["Description"])
        counterparty = desc.split("/")[-1] if "/" in desc else "UNKNOWN"
        category = "PARTNER_TOPUP" if direction == "CR" else "BILLER_REPLENISH"

        normalized_valid.append(
            {
                "mutation_id": f"FCSB-{direction}-{compact_date}-{idx:04d}",
                "settlement_date": r["Value_Date"],
                "bank_code": "FCSB",
                "account_no": r["Account_No"],
                "reference_no": r["Reference_No"],
                "description": desc,
                "direction": direction,
                "mutation_category": category,
                "counterparty_code": counterparty,
                "raw_amount_str": str(amt),
                "amount_idr": amt,
                "running_balance_idr": r["Running_Balance"],
                "_source_file": r["_source_file"],
                "_source_row": r["_source_row"],
                "_file_sha256": r["_file_sha256"],
                "_ingested_at": r["_ingested_at"],
                "_source_version": r["_source_version"],
            }
        )

    res.valid_rows = normalized_valid
    return res


def parse_voucherhub_csv_drop(file_path: pathlib.Path | str) -> ParseResult:
    """Parses VoucherHub reseller platform EOD CSV drop."""
    contract = load_contract("voucherhub")
    return parse_and_validate_file(file_path, contract)


def _safe_decimal_str(val: Any) -> Decimal:
    try:
        if val is None or str(val).strip() == "":
            return Decimal("0.00")
        return Decimal(str(val)).quantize(Decimal("0.01"))
    except Exception:
        return Decimal("0.00")


def _safe_date_str(val: Any) -> str:
    s = str(val or "").strip()
    if len(s) >= 10:
        cand = s[:10]
        try:
            datetime.date.fromisoformat(cand)
            return cand
        except ValueError:
            pass
    return "1970-01-01"


def _safe_ts_str(val: Any, fallback_date: str) -> str:
    s = str(val or "").strip()
    if len(s) >= 19:
        cand = s[:19].replace("T", " ")
        try:
            datetime.datetime.strptime(cand, "%Y-%m-%d %H:%M:%S")
            return cand
        except ValueError:
            pass
    return f"{fallback_date} 00:00:00"


def sink_contract_quarantined_rows(
    source: str,
    file_name: str,
    quarantined_rows: list[dict[str, Any]],
    append: bool = True,
) -> int:
    """Persists Gate 1 contract-quarantined rows to ClickHouse raw.contract_quarantine_failures and Iceberg quarantine.input_failures."""
    if not quarantined_rows:
        return 0

    from dlt_ingest.iceberg_catalog import commit_rows_to_iceberg
    from dlt_ingest.manifest import execute_clickhouse_sql

    execute_clickhouse_sql("CREATE DATABASE IF NOT EXISTS raw")
    execute_clickhouse_sql(
        """
        CREATE TABLE IF NOT EXISTS raw.contract_quarantine_failures (
            tx_id String,
            transaction_id String,
            transaction_timestamp DateTime,
            transaction_date Date,
            organization_code String,
            partner_id String,
            partner_name String,
            customer_name String,
            product_code String,
            product_name String,
            amount Decimal(18, 2),
            customer_price Decimal(18, 2),
            wholesale_cost_hpp Decimal(18, 2),
            source_sheet_status String,
            source_file_origin String,
            failure_reasons Array(String),
            failure_count UInt32,
            quarantined_at DateTime
        ) ENGINE = MergeTree()
        ORDER BY (transaction_date, source_file_origin, tx_id)
        """
    )

    now_sec = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    iceberg_rows: list[dict[str, Any]] = []
    ch_lines: list[str] = []

    for r in quarantined_rows:
        raw_reasons = r.get("failure_reasons")
        if isinstance(raw_reasons, str):
            try:
                reasons = json.loads(raw_reasons)
            except Exception:
                reasons = [raw_reasons]
        elif isinstance(raw_reasons, list):
            reasons = [str(x) for x in raw_reasons]
        else:
            reasons = [str(r.get("failure_reason") or r.get("_quarantine_reason") or "CONTRACT_VIOLATION")]

        t_date = _safe_date_str(
            r.get("settlement_date")
            or r.get("transaction_date")
            or r.get("Tanggal Transaksi")
            or r.get("Value_Date")
        )
        t_ts = _safe_ts_str(r.get("transaction_timestamp") or r.get("biller_timestamp"), t_date)
        org = str(
            r.get("organization_code")
            or ("VOUCHERHUB" if "voucherhub" in source else source.upper())
        )
        tx_id = str(r.get("tx_id") or r.get("settlement_id") or r.get("Reference_No") or f"ROW_{r.get('_source_row', 0)}")
        amt = _safe_decimal_str(r.get("denom_idr") or r.get("amount") or r.get("wholesale_deducted_idr") or r.get("Jumlah") or r.get("Credit_Amount"))
        cprice = _safe_decimal_str(r.get("selling_price_idr") or r.get("customer_price") or amt)
        hpp = _safe_decimal_str(r.get("wholesale_cost_hpp") or r.get("wholesale_deducted_idr") or amt)
        src_origin = f"{source}:{r.get('_source_file', file_name)}#row{r.get('_source_row', 0)}"

        iceberg_rows.append(
            {
                "tx_id": tx_id,
                "transaction_id": tx_id,
                "transaction_timestamp": t_ts,
                "transaction_date": t_date,
                "organization_code": org,
                "partner_id": str(r.get("reseller_id") or r.get("partner_id") or ""),
                "partner_name": str(r.get("reseller_name") or r.get("partner_name") or ""),
                "customer_name": str(r.get("msisdn") or ""),
                "product_code": str(r.get("product_code") or r.get("sku_code") or ""),
                "product_name": str(r.get("product_name") or r.get("Keterangan") or r.get("Description") or ""),
                "amount": amt,
                "customer_price": cprice,
                "wholesale_cost_hpp": hpp,
                "source_sheet_status": str(r.get("source_sheet_status") or r.get("biller_status") or r.get("status") or "QUARANTINED"),
                "source_file_origin": src_origin,
                "failure_reasons": json.dumps(reasons),
                "failure_count": len(reasons),
                "quarantined_at": now_sec,
            }
        )
        ch_lines.append(
            json.dumps(
                {
                    "tx_id": tx_id,
                    "transaction_id": tx_id,
                    "transaction_timestamp": t_ts,
                    "transaction_date": t_date,
                    "organization_code": org,
                    "partner_id": str(r.get("reseller_id") or r.get("partner_id") or ""),
                    "partner_name": str(r.get("reseller_name") or r.get("partner_name") or ""),
                    "customer_name": str(r.get("msisdn") or ""),
                    "product_code": str(r.get("product_code") or r.get("sku_code") or ""),
                    "product_name": str(r.get("product_name") or r.get("Keterangan") or r.get("Description") or ""),
                    "amount": str(amt),
                    "customer_price": str(cprice),
                    "wholesale_cost_hpp": str(hpp),
                    "source_sheet_status": str(r.get("source_sheet_status") or r.get("biller_status") or r.get("status") or "QUARANTINED"),
                    "source_file_origin": src_origin,
                    "failure_reasons": reasons,
                    "failure_count": len(reasons),
                    "quarantined_at": now_sec,
                }
            )
        )

    if ch_lines:
        execute_clickhouse_sql(
            "INSERT INTO raw.contract_quarantine_failures FORMAT JSONEachRow\n" + "\n".join(ch_lines)
        )
    commit_rows_to_iceberg(
        namespace="quarantine",
        table_name="input_failures",
        rows=iceberg_rows,
        append=append,
    )
    return len(iceberg_rows)

"""
telcopay_orchestration/sensors/stream_sensor.py
===============================================
TelcoPay Lakehouse - Stream Landing Sensor (Guard 0 Defensive Filtering).
"""


import logging
import os
import re
from datetime import date, datetime

import pyarrow.fs as pafs
from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor

from ledger.config import _require_or_local_default

logger = logging.getLogger("telcopay.sensor.stream")

STREAM_FILE_REGEX = re.compile(
    r"^stream_(?P<date>\d{8})_(?:historical|(?:\d{8}_\d{6}(?:_[a-zA-Z0-9]+)?_[a-zA-Z0-9]+))\.parquet$"
)

DEFAULT_MIN_PARTITION_DATE = date(2024, 6, 1)
DEFAULT_MAX_PARTITION_DATE = date(2027, 12, 31)


def validate_guard0_file(
    file_name: str,
    min_date: date | None = None,
    max_date: date | None = None,
) -> tuple[bool, str | None, str | None]:
    """
    Guard 0 Pre-Sensor Firewall:
    Validates file extension, regex structure, calendar sanity, and partition boundaries.
    """
    if not file_name.endswith(".parquet"):
        return False, None, "INVALID_EXTENSION"

    match = STREAM_FILE_REGEX.match(file_name)
    if not match:
        return False, None, "MALFORMED_NAME_PATTERN"

    date_raw = match.group("date")
    try:
        parsed_dt = datetime.strptime(date_raw, "%Y%m%d").date()
    except ValueError:
        return False, None, "INVALID_CALENDAR_DATE"

    effective_min = min_date or DEFAULT_MIN_PARTITION_DATE
    effective_max = max_date or DEFAULT_MAX_PARTITION_DATE

    if parsed_dt < effective_min or parsed_dt > effective_max:
        return (
            False,
            None,
            f"OUT_OF_BOUNDS_DATE: {parsed_dt} outside allowed [{effective_min} .. {effective_max}]",
        )

    formatted_date = parsed_dt.strftime("%Y-%m-%d")
    return True, formatted_date, None


def is_partition_in_flight(
    context: SensorEvaluationContext,
    partition_date: str,
    job_name: str = "telcopay_daily_partitioned_elt",
) -> bool:
    """Checks Dagster instance run storage to detect if a run for `partition_date` is currently active."""
    if not getattr(context, "instance", None):
        return False

    try:
        from dagster import DagsterRunStatus, RunsFilter

        active_runs = context.instance.get_runs(
            filters=RunsFilter(
                job_name=job_name,
                statuses=[
                    DagsterRunStatus.QUEUED,
                    DagsterRunStatus.STARTING,
                    DagsterRunStatus.STARTED,
                ],
                tags={"execution_date": partition_date},
            ),
            limit=1,
        )
        return len(active_runs) > 0
    except Exception as e:
        context.log.warning("[Guard 0] Unable to verify in-flight runs for partition %s: %s", partition_date, e)
        return False


@sensor(
    job_name="telcopay_daily_partitioned_elt",
    minimum_interval_seconds=60,
    description="Monitors GCS / MinIO Bronze for new stream Parquet files with Guard 0 defensive filtering.",
)
def stream_landing_sensor(context: SensorEvaluationContext):
    endpoint = os.getenv("AWS_ENDPOINT_URL", os.getenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000"))
    access_key = _require_or_local_default("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = _require_or_local_default("AWS_SECRET_ACCESS_KEY", "minioadmin")
    bucket = os.getenv("BUCKET_NAME", os.getenv("S3_BUCKET_NAME", "telcopay-data-lake-raw"))
    prefix = os.getenv("STORAGE_PREFIX", "bronze/core_transactions")

    if os.getenv("STORAGE_BACKEND") == "gcs" or "storage.googleapis.com" in endpoint:
        s3_fs = pafs.GcsFileSystem()
    else:
        scheme = "http"
        if "://" in endpoint:
            scheme, endpoint = endpoint.split("://", 1)

        s3_fs = pafs.S3FileSystem(
            access_key=access_key,
            secret_key=secret_key,
            endpoint_override=endpoint,
            scheme=scheme,
        )

    full_dir = f"{bucket}/{prefix}"
    selector = pafs.FileSelector(full_dir, recursive=True)
    try:
        file_infos = s3_fs.get_file_info(selector)
    except Exception as e:
        context.log.warning("[Guard 0] Could not list storage path %s: %s", full_dir, e)
        return SensorResult()

    try:
        last_mtime = float(context.cursor) if context.cursor else 0.0
    except (ValueError, TypeError):
        last_mtime = 0.0

    new_files = [info for info in file_infos if info.type == pafs.FileType.File and info.mtime.timestamp() > last_mtime]
    if not new_files:
        return SensorResult()

    valid_files_by_partition: dict[str, list[tuple[str, float]]] = {}
    rejected_mtimes: list[float] = []

    for info in new_files:
        mtime_sec = info.mtime.timestamp()
        file_name = os.path.basename(info.path)
        is_valid, part_date, reason = validate_guard0_file(file_name)

        if not is_valid or part_date is None:
            rejected_mtimes.append(mtime_sec)
            context.log.warning("[Guard 0] Intercepted and discarded '%s': %s (mtime=%s)", file_name, reason, mtime_sec)
            continue

        valid_files_by_partition.setdefault(part_date, []).append((file_name, mtime_sec))

    run_requests = []
    processed_mtimes = list(rejected_mtimes)

    for p_date in sorted(valid_files_by_partition.keys()):
        file_entries = valid_files_by_partition[p_date]
        batch_count = len(file_entries)

        if is_partition_in_flight(context, p_date, "telcopay_daily_partitioned_elt"):
            context.log.info(
                "[Guard 0] In-flight run detected for partition %s. Holding %d micro-batch file(s).",
                p_date,
                batch_count,
            )
            continue

        partition_mtimes = [m for _, m in file_entries]
        processed_mtimes.extend(partition_mtimes)
        max_batch_mtime = max(partition_mtimes)

        run_requests.append(
            RunRequest(
                run_key=f"stream_trigger_{p_date}_{int(max_batch_mtime)}",
                partition_key=p_date,
                tags={
                    "execution_date": p_date,
                    "triggered_by": "stream_landing_sensor",
                    "coalesced_file_count": str(batch_count),
                },
            )
        )

    new_cursor = max(processed_mtimes) if processed_mtimes else last_mtime
    final_cursor = max(last_mtime, new_cursor)
    return SensorResult(run_requests=run_requests, cursor=str(final_cursor))

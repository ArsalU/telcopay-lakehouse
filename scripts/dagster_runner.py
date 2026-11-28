"""
scripts/dagster_runner.py
=========================
Helper script to inspect and launch daily runs in Dagster for TelcoPay Lakehouse.
Triggers runs via Dagster GraphQL API so they are fully tracked and visible in Dagster UI.
"""

import os
import subprocess
import sys
import time

import requests

DAGSTER_GRAPHQL_URL = os.environ.get("DAGSTER_GRAPHQL_URL", "http://127.0.0.1:3000/graphql")


def launch_daily_run(partition_date: str):
    """
    Launch a run in Dagster for the specified partition date (e.g. '2026-06-01').
    Uses GraphQL mutation launchRun to create an official Dagster run.
    """
    mutation = """
    mutation LaunchPartitionedRun($executionParams: ExecutionParams!) {
      launchRun(executionParams: $executionParams) {
        __typename
        ... on LaunchRunSuccess {
          run {
            runId
            status
            pipelineName
            tags {
              key
              value
            }
          }
        }
        ... on RunConfigValidationInvalid {
          errors {
            message
            reason
          }
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """

    execution_params = {
        "selector": {
            "repositoryLocationName": "telcopay_orchestration",
            "repositoryName": "__repository__",
            "pipelineName": "telcopay_daily_partitioned_elt",
        },
        "executionMetadata": {
            "tags": [
                {"key": "dagster/partition", "value": partition_date},
                {"key": "execution_date", "value": partition_date},
            ]
        },
        "mode": "default",
    }

    for attempt in range(6):
        resp = requests.post(
            DAGSTER_GRAPHQL_URL,
            json={"query": mutation, "variables": {"executionParams": execution_params}},
        )
        data = resp.json()
        launch_info = data.get("data", {}).get("launchRun", {})
        if launch_info.get("__typename") == "PythonError" and (
            "UNAVAILABLE" in launch_info.get("message", "")
            or "UserCodeUnreachable" in launch_info.get("message", "")
        ):
            print(f"User code server waking up... retrying launch in 5s (attempt {attempt + 1}/6)...", flush=True)
            time.sleep(5)
            continue
        return data
    return data


def terminate_run(run_id: str, dagster_url: str = DAGSTER_GRAPHQL_URL):
    mutation = """
    mutation Terminate($runId: String!) {
      terminateRun(runId: $runId) {
        __typename
        ... on TerminateRunSuccess {
          run {
            runId
            status
          }
        }
        ... on TerminateRunFailure {
          message
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """
    resp = requests.post(dagster_url, json={"query": mutation, "variables": {"runId": run_id}})
    return resp.json()


def terminate_all_active_runs(dagster_url: str = DAGSTER_GRAPHQL_URL) -> None:
    """
    Terminates all runs in QUEUED, STARTING, or STARTED state via Dagster's GraphQL API (G-02).
    """
    list_query = """
    query ActiveRuns {
        runsOrError(filter: {statuses: [QUEUED, STARTING, STARTED]}) {
            ... on Runs {
                results { runId pipelineName status }
            }
        }
    }
    """
    response = requests.post(dagster_url, json={"query": list_query}, timeout=15)
    runs = response.json().get("data", {}).get("runsOrError", {}).get("results", [])

    if not runs:
        print("No active runs found.")
        return

    for run in runs:
        run_id = run["runId"]
        print(f"Terminating run {run_id} ({run['pipelineName']}, status={run['status']})...")
        terminate_run(run_id, dagster_url)
        print(f"  -> Termination request sent for {run_id}")


def reload_location(location_name: str = "telcopay_orchestration"):
    mutation = """
    mutation Reload($location: String!) {
      reloadRepositoryLocation(repositoryLocationName: $location) {
        __typename
        ... on WorkspaceLocationEntry {
          name
          locationOrLoadError {
            __typename
          }
        }
        ... on PythonError {
          message
        }
      }
    }
    """
    resp = requests.post(DAGSTER_GRAPHQL_URL, json={"query": mutation, "variables": {"location": location_name}})
    return resp.json()


def materialize_metrics(partition_date: str | None = None):
    return materialize_asset("telcopay_pipeline_metrics", partition_date)


def materialize_asset(asset_key: str, partition_date: str | None = None):
    mutation = """
    mutation LaunchAssetMaterialization($executionParams: ExecutionParams!) {
      launchRun(executionParams: $executionParams) {
        __typename
        ... on LaunchRunSuccess {
          run {
            runId
            status
          }
        }
        ... on RunConfigValidationInvalid {
          errors {
            message
          }
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """
    tags = []
    if partition_date:
        tags = [
            {"key": "dagster/partition", "value": partition_date},
            {"key": "execution_date", "value": partition_date},
        ]
    execution_params = {
        "selector": {
            "repositoryLocationName": "telcopay_orchestration",
            "repositoryName": "__repository__",
            "pipelineName": "__ASSET_JOB",
            "assetSelection": [{"path": [asset_key]}],
        },
        "executionMetadata": {"tags": tags},
        "mode": "default",
    }
    resp = requests.post(
        DAGSTER_GRAPHQL_URL,
        json={"query": mutation, "variables": {"executionParams": execution_params}},
    )
    return resp.json()


def wait_for_run(run_id: str, timeout_sec: int = 1800):
    query = """
    query GetRunStatus($runId: ID!) {
      runOrError(runId: $runId) {
        __typename
        ... on Run {
          status
        }
      }
    }
    """
    start_time = time.time()
    last_print = 0.0
    print(f"Tracking run {run_id}...", flush=True)
    while time.time() - start_time < timeout_sec:
        resp = requests.post(DAGSTER_GRAPHQL_URL, json={"query": query, "variables": {"runId": run_id}}).json()
        run_data = resp.get("data", {}).get("runOrError", {})
        if run_data.get("__typename") == "Run":
            status = run_data.get("status")
            if time.time() - last_print > 15:
                print(f"  [{int(time.time() - start_time)}s] Run {run_id} status: {status}", flush=True)
                last_print = time.time()
            if status in ["SUCCESS", "FAILURE", "CANCELED"]:
                print(f"Run {run_id} finished with status: {status}", flush=True)
                return status
        time.sleep(3)
    print(f"Run {run_id} timed out after {timeout_sec}s.", flush=True)
    return "TIMED_OUT"


def stream_educational_dagster_run(partition_date: str) -> tuple[bool, str]:
    """
    Launches telcopay_daily_partitioned_elt via GraphQL, prints live run URLs,
    and streams educational 6-Zone progress cards as each zone completes.
    """
    res = launch_daily_run(partition_date)
    launch_info = res.get("data", {}).get("launchRun", {})
    if launch_info.get("__typename") != "LaunchRunSuccess":
        print(f"Failed to launch run for {partition_date}: {res}", flush=True)
        return False, ""

    run_id = launch_info["run"]["runId"]
    base_web = os.environ.get("DAGSTER_WEBSERVER_URL", "http://127.0.0.1:3000").rstrip("/")
    run_url = f"{base_web}/runs/{run_id}"
    lineage_url = f"{base_web}/asset-groups"

    print("\n" + "=" * 88, flush=True)
    print("  LAUNCHING LIVE DAGSTER 6-ZONE RUN: telcopay_daily_partitioned_elt", flush=True)
    print(f"  Partition Settlement Date : {partition_date}", flush=True)
    print(f"  Live Dagster Run URL      : {run_url}", flush=True)
    print(f"  6-Zone Lineage Graph      : {lineage_url}", flush=True)
    print("=" * 88 + "\n", flush=True)

    announced_zones = set()
    start_time = time.time()
    last_print = 0.0

    while time.time() - start_time < 600:
        info = get_step_stats(run_id)
        status = info.get("status", "UNKNOWN")
        step_stats = info.get("stepStats", [])
        completed_steps = {s["stepKey"]: s["status"] for s in step_stats}

        zone1_steps = [
            "ods_live_transactions",
            "source_1_telcopay_oltp_cdc", "source_1_ledger_postings_cdc",
            "source_2_master_api_sync", "source_3_coretelco_biller_sftp",
            "source_4_bank_mutations_bnv_fcsb", "source_5_voucherhub_csv",
            "telcopay_bronze_lookups"
        ]
        if "zone1" not in announced_zones and any(completed_steps.get(s) == "SUCCESS" for s in zone1_steps):
            if all(completed_steps.get(s) in ("SUCCESS", "SKIPPED") for s in zone1_steps):
                print("  [Zone 1: Ingestion]          Synced 5 multi-modal upstream sources into ClickHouse raw.* & MinIO", flush=True)
                announced_zones.add("zone1")

        if "dbt" not in announced_zones and completed_steps.get("telcopay_dbt_assets") == "SUCCESS":
            print("  [Zones 2-5: Medallion OLAP]  Built Bronze staging, Silver SCD2, Quarantine DLQ & Gold Marts", flush=True)
            announced_zones.add("dbt")

        if "zone6" not in announced_zones and completed_steps.get("telcopay_pipeline_metrics") == "SUCCESS":
            print("  [Zone 6: Reconciliation]     Evaluated 5-Leg Financial Conservation & 4 Dagster Asset Checks", flush=True)
            announced_zones.add("zone6")

        if status in ("SUCCESS", "FAILURE", "CANCELED"):
            if status == "SUCCESS":
                print(f"\n  Dagster run {run_id[:8]} completed with status: SUCCESS in {int(time.time() - start_time)}s!", flush=True)
            else:
                print(f"\n  Dagster run {run_id[:8]} finished with status: {status}", flush=True)
            return status == "SUCCESS", run_id

        if time.time() - last_print > 10:
            print(f"  ... executing Dagster pipeline [{int(time.time() - start_time)}s elapsed, status={status}] ...", flush=True)
            last_print = time.time()

        time.sleep(2)

    print(f"Run {run_id} timed out after 600s.", flush=True)
    return False, run_id


def execute_day(partition_date: str):
    success, _ = stream_educational_dagster_run(partition_date)
    return success


def get_step_stats(run_id: str):
    query = """
    query GetRunSteps($runId: ID!) {
      runOrError(runId: $runId) {
        __typename
        ... on Run {
          status
          stepStats {
            stepKey
            status
          }
        }
      }
    }
    """
    resp = requests.post(DAGSTER_GRAPHQL_URL, json={"query": query, "variables": {"runId": run_id}}).json()
    return resp.get("data", {}).get("runOrError", {})


def get_run_logs(run_id: str):
    query = """
    query GetLogs($runId: ID!) {
      logsForRun(runId: $runId) {
        __typename
        ... on EventConnection {
          events {
            __typename
            ... on MessageEvent {
              message
              timestamp
              level
              stepKey
            }
          }
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """
    resp = requests.post(DAGSTER_GRAPHQL_URL, json={"query": query, "variables": {"runId": run_id}}).json()
    return resp.get("data", {}).get("logsForRun", {}).get("events", [])


def list_recent_runs(limit: int = 10):
    query = """
    query GetRuns($limit: Int) {
      runsOrError(limit: $limit) {
        __typename
        ... on Runs {
          results {
            runId
            status
            pipelineName
            tags {
              key
              value
            }
          }
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """
    resp = requests.post(DAGSTER_GRAPHQL_URL, json={"query": query, "variables": {"limit": limit}}).json()
    return resp.get("data", {}).get("runsOrError", {}).get("results", [])


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "list":
        runs = list_recent_runs(limit=15)
        print(f"Total recent runs: {len(runs)}")
        for r in runs:
            tags_dict = {t["key"]: t["value"] for t in r.get("tags", [])}
            exec_date = tags_dict.get("execution_date") or tags_dict.get("dagster/partition") or "N/A"
            print(
                f"Run {r['runId'][:8]} | Status: {r['status']:<10} | Job: {r['pipelineName']:<28} | Date: {exec_date}"
            )
    elif len(sys.argv) > 1 and sys.argv[1] == "steps":
        target = sys.argv[2]
        runs = list_recent_runs(limit=30)
        matched_id = target
        for r in runs:
            if r["runId"].startswith(target):
                matched_id = r["runId"]
                break
        info = get_step_stats(matched_id)
        print(f"Run {matched_id} Status: {info.get('status')}")
        for s in info.get("stepStats", []):
            print(f"  - {s.get('stepKey')}: {s.get('status')}")
    elif len(sys.argv) > 1 and sys.argv[1] == "logs":
        target = sys.argv[2]
        runs = list_recent_runs(limit=30)
        matched_id = target
        for r in runs:
            if r["runId"].startswith(target):
                matched_id = r["runId"]
                break
        events = get_run_logs(matched_id)
        print(f"Recent logs for {matched_id} ({len(events)} events):")
        for ev in events[-30:]:
            print(f"[{ev.get('level', 'INFO')}] {ev.get('stepKey', 'system')}: {ev.get('message', '')}")
    elif len(sys.argv) > 1 and sys.argv[1] == "errors":
        target = sys.argv[2]
        runs = list_recent_runs(limit=30)
        matched_id = target
        for r in runs:
            if r["runId"].startswith(target):
                matched_id = r["runId"]
                break
        events = get_run_logs(matched_id)
        print(f"Errors and warnings for {matched_id}:")
        for ev in events:
            if (
                ev.get("level") in ["ERROR", "CRITICAL", "WARNING"]
                or "fail" in ev.get("message", "").lower()
                or "error" in ev.get("message", "").lower()
            ):
                print(f"[{ev.get('level', 'INFO')}] {ev.get('stepKey', 'system')}: {ev.get('message', '')}")
    elif len(sys.argv) > 1 and sys.argv[1] == "status":
        if len(sys.argv) > 2:
            target = sys.argv[2]
            runs = list_recent_runs(limit=30)
            matched_id = target
            for r in runs:
                if r["runId"].startswith(target):
                    matched_id = r["runId"]
                    break
            status = wait_for_run(matched_id, timeout_sec=10)
            print(f"Current Status of {matched_id}: {status}")
        else:
            runs = list_recent_runs(limit=10)
            for r in runs:
                print(f"Run {r['runId'][:8]} | Status: {r['status']:<10} | Job: {r['pipelineName']}")
    elif len(sys.argv) > 1 and sys.argv[1] == "terminate":
        target = sys.argv[2]
        runs = list_recent_runs(limit=30)
        matched_id = target
        for r in runs:
            if r["runId"].startswith(target):
                matched_id = r["runId"]
                break
        print(f"Terminating {matched_id}...")
        print(terminate_run(matched_id))
    elif len(sys.argv) > 1 and sys.argv[1] == "terminate-all":
        terminate_all_active_runs()
    elif len(sys.argv) > 1 and sys.argv[1] == "reload":
        print("Reloading location in Dagster...")
        print(reload_location())
    elif len(sys.argv) > 1 and sys.argv[1] == "materialize":
        asset_name = sys.argv[2] if len(sys.argv) > 2 else "ods_live_transactions"
        part_dt = sys.argv[3] if len(sys.argv) > 3 else None
        print(f"Materializing asset '{asset_name}' in Dagster...")
        res = materialize_asset(asset_name, part_dt)
        run_info = res.get("data", {}).get("launchRun", {})
        if run_info.get("__typename") == "LaunchRunSuccess":
            run_id = run_info["run"]["runId"]
            status = wait_for_run(run_id, timeout_sec=120)
            sys.exit(0 if status == "SUCCESS" else 1)
        else:
            print(f"Failed to materialize {asset_name}: {res}")
            sys.exit(1)
    elif len(sys.argv) > 1 and sys.argv[1] == "metrics":
        start_day = int(sys.argv[2]) if len(sys.argv) > 2 else 1
        end_day = int(sys.argv[3]) if len(sys.argv) > 3 else 3
        print(f"Materializing telcopay_pipeline_metrics for June {start_day}-{end_day} in Dagster...")
        for d in range(start_day, end_day + 1):
            dt = f"2026-06-{d:02d}"
            print(f"Materializing partition {dt}...")
            res = materialize_metrics(dt)
            run_info = res.get("data", {}).get("launchRun", {})
            if run_info.get("__typename") == "LaunchRunSuccess":
                run_id = run_info["run"]["runId"]
                wait_for_run(run_id, timeout_sec=60)
            else:
                print(f"Failed on {dt}: {res}")
        print(f"All partitions {start_day} to {end_day} materialized for telcopay_pipeline_metrics!")
    elif len(sys.argv) > 1 and sys.argv[1] == "range":
        start_day = int(sys.argv[2])
        end_day = int(sys.argv[3])
        pause_sec = int(sys.argv[4]) if len(sys.argv) > 4 else 90
        print(f"Executing daily runs from June {start_day} to June {end_day}, 2026 (Cooldown: {pause_sec}s)...")
        for d in range(start_day, end_day + 1):
            dt = f"2026-06-{d:02d}"
            ok = execute_day(dt)
            if not ok:
                print(f"Aborting sequence due to failure on {dt}.")
                sys.exit(1)
            if d < end_day:
                print(
                    f"\n[Cooldown] Run for {dt} successful! Flushing ClickHouse caches and pausing for {pause_sec}s...\n",
                    flush=True,
                )
                try:
                    subprocess.run(
                        [
                            "docker",
                            "exec",
                            "telcopay_clickhouse_prod",
                            "clickhouse-client",
                            "--query",
                            "SYSTEM DROP MARK CACHE; SYSTEM DROP UNCOMPRESSED CACHE;",
                        ],
                        capture_output=True,
                        timeout=15,
                    )
                except Exception as e:
                    print(f"Warning: Could not flush ClickHouse cache: {e}", flush=True)
                time.sleep(pause_sec)
        print("\nAll daily runs completed successfully!")
    else:
        test_date = sys.argv[1] if len(sys.argv) > 1 else "2026-06-01"
        ok = execute_day(test_date)
        sys.exit(0 if ok else 1)

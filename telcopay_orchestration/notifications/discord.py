"""
telcopay_orchestration/notifications/discord.py
===============================================
Captain Hook: Discord Notification Client for TelcoPay Lakehouse.
Dispatches structured embed cards for:
  - 5-Leg EOD Reconciliation circuit breaker breaches (`CRITICAL_VARIANCE`)
  - Tiered Gate 1 / Gate 2 quarantine spikes
  - Daily partition funnel scorecards
"""


import json
import logging
import os
import urllib.error
import urllib.request
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger("telcopay.notifications.discord")


def get_alerts_url() -> str:
    """Returns the configured Discord alerts webhook URL from the environment."""
    return os.getenv("DISCORD_ALERTS_WEBHOOK_URL", os.getenv("ALERT_WEBHOOK_URL", "")).strip()


def get_activity_url() -> str:
    """Returns the configured Discord activity webhook URL from the environment."""
    return os.getenv("DISCORD_ACTIVITY_WEBHOOK_URL", os.getenv("ACTIVITY_WEBHOOK_URL", "")).strip()


DISCORD_ALERTS_URL = get_alerts_url()
DISCORD_ACTIVITY_URL = get_activity_url()
DAGSTER_BASE_URL = os.getenv("DAGSTER_BASE_URL", "http://127.0.0.1:3000").rstrip("/")

COLOR_CRITICAL_RED = 15158332     # 0xE74C3C
COLOR_WARNING_YELLOW = 15844367   # 0xF1C40F
COLOR_SUCCESS_GREEN = 3066993     # 0x2ECC71
COLOR_INFO_BLUE = 3447003         # 0x3498DB


def post_discord_webhook(url: str, payload: dict[str, Any], timeout_sec: float = 5.0) -> bool:
    """
    Safely dispatches a JSON payload to a Discord webhook URL.
    Never raises unhandled exceptions that could interrupt pipeline execution.
    """
    if not url:
        logger.warning("[Captain Hook] Webhook URL is empty; skipping Discord notification.")
        return False

    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url=url,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "TelcoPay-Lakehouse-CaptainHook/1.0",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout_sec) as response:
            return response.status in (200, 204)
    except urllib.error.HTTPError as e:
        logger.warning("[Captain Hook] Discord webhook returned HTTP %s: %s", e.code, e.reason)
        return False
    except urllib.error.URLError as e:
        logger.warning("[Captain Hook] Network failure connecting to Discord webhook: %s", e.reason)
        return False
    except Exception as e:
        logger.warning("[Captain Hook] Unexpected error during Discord dispatch: %s", e)
        return False


def send_alert_card(
    title: str,
    description: str,
    fields: list[dict[str, Any]] | None = None,
    severity: str = "CRITICAL",
    run_id: str | None = None,
    partition_date: str | None = None,
    webhook_url: str | None = None,
) -> bool:
    """Sends a structured alert card to the Discord alerts channel."""
    target_url = webhook_url or get_alerts_url()
    color = COLOR_CRITICAL_RED
    if severity.upper() == "WARNING":
        color = COLOR_WARNING_YELLOW
    elif severity.upper() == "INFO":
        color = COLOR_INFO_BLUE

    embed_fields = list(fields or [])
    if partition_date:
        embed_fields.insert(0, {"name": "Execution Date", "value": f"`{partition_date}`", "inline": True})
    if run_id:
        embed_fields.append(
            {
                "name": "Dagster Run ID",
                "value": f"[`{run_id[:18]}...`]({DAGSTER_BASE_URL}/runs/{run_id})",
                "inline": False,
            }
        )

    timestamp_iso = datetime.now(UTC).isoformat()
    payload = {
        "username": "Captain Hook [Alerts]",
        "avatar_url": "https://dagster.io/images/dagster-logo.png",
        "embeds": [
            {
                "title": title,
                "description": description,
                "color": color,
                "fields": embed_fields,
                "footer": {"text": "TelcoPay Lakehouse - Production Sentinel"},
                "timestamp": timestamp_iso,
            }
        ],
    }
    return post_discord_webhook(target_url, payload)


def send_activity_card(
    title: str,
    description: str,
    fields: list[dict[str, Any]] | None = None,
    partition_date: str | None = None,
    run_id: str | None = None,
    webhook_url: str | None = None,
) -> bool:
    """Sends an operational activity scorecard to the Discord activity feed."""
    target_url = webhook_url or get_activity_url()
    embed_fields = list(fields or [])
    if partition_date:
        embed_fields.insert(0, {"name": "Execution Date", "value": f"`{partition_date}`", "inline": True})
    if run_id:
        embed_fields.append(
            {
                "name": "Dagster Run ID",
                "value": f"[`{run_id[:18]}...`]({DAGSTER_BASE_URL}/runs/{run_id})",
                "inline": False,
            }
        )

    timestamp_iso = datetime.now(UTC).isoformat()
    payload = {
        "username": "Captain Hook [Activity]",
        "avatar_url": "https://dagster.io/images/dagster-logo.png",
        "embeds": [
            {
                "title": title,
                "description": description,
                "color": COLOR_SUCCESS_GREEN,
                "fields": embed_fields,
                "footer": {"text": "TelcoPay Lakehouse - Operational Funnel Feed"},
                "timestamp": timestamp_iso,
            }
        ],
    }
    return post_discord_webhook(target_url, payload)

"""
tests/test_notifications.py
===========================
Unit Test Suite for Captain Hook Discord Notifications, Failure Sensors,
and Reconciliation Circuit Breakers in `telcopay_orchestration`.
"""

from __future__ import annotations

import urllib.error
from unittest.mock import MagicMock, patch

from dagster import AssetCheckSeverity

from telcopay_orchestration.assets.monitoring import (
    evaluate_reconciliation_circuit_breaker,
    ods_to_gold_parity_check,
    quarantine_rate_check,
    revenue_integrity_check,
)
from telcopay_orchestration.notifications.discord import (
    COLOR_CRITICAL_RED,
    COLOR_SUCCESS_GREEN,
    COLOR_WARNING_YELLOW,
    post_discord_webhook,
    send_activity_card,
    send_alert_card,
)
from telcopay_orchestration.sensors.alert_sensors import handle_pipeline_failure_alert


class TestDiscordNotificationClient:
    """Validates the core Discord webhook dispatcher."""

    @patch("urllib.request.urlopen")
    def test_post_webhook_success(self, mock_urlopen):
        mock_response = MagicMock()
        mock_response.status = 204
        mock_urlopen.return_value.__enter__.return_value = mock_response

        success = post_discord_webhook("https://discord.com/api/webhooks/mock", {"content": "test"})
        assert success is True
        mock_urlopen.assert_called_once()

    def test_post_webhook_empty_url_returns_false(self):
        assert post_discord_webhook("", {"content": "test"}) is False

    @patch("urllib.request.urlopen")
    def test_post_webhook_http_error_handled_gracefully(self, mock_urlopen):
        mock_urlopen.side_effect = urllib.error.HTTPError(
            url="http://mock", code=404, msg="Not Found", hdrs={}, fp=None
        )
        assert post_discord_webhook("https://discord.com/api/webhooks/mock", {"content": "test"}) is False

    @patch("urllib.request.urlopen")
    def test_post_webhook_network_error_handled_gracefully(self, mock_urlopen):
        mock_urlopen.side_effect = urllib.error.URLError(reason="Connection refused")
        assert post_discord_webhook("https://discord.com/api/webhooks/mock", {"content": "test"}) is False

    @patch("telcopay_orchestration.notifications.discord.post_discord_webhook")
    def test_send_alert_card_formatting(self, mock_post):
        mock_post.return_value = True

        send_alert_card(
            title="Test Alert",
            description="Pipeline failure occurred.",
            fields=[{"name": "Stage", "value": "Silver", "inline": True}],
            severity="CRITICAL",
            run_id="run-1234567890abcdef",
            partition_date="2026-06-01",
            webhook_url="https://discord.com/api/webhooks/alerts",
        )

        mock_post.assert_called_once()
        url, payload = mock_post.call_args[0]
        assert url == "https://discord.com/api/webhooks/alerts"
        embed = payload["embeds"][0]
        assert embed["title"] == "Test Alert"
        assert embed["color"] == COLOR_CRITICAL_RED
        field_names = [f["name"] for f in embed["fields"]]
        assert "Execution Date" in field_names
        assert "Dagster Run ID" in field_names

    @patch("telcopay_orchestration.notifications.discord.post_discord_webhook")
    def test_send_alert_card_warning_color(self, mock_post):
        mock_post.return_value = True

        send_alert_card(
            title="Warning",
            description="Quarantine warning.",
            severity="WARNING",
            webhook_url="https://discord.com/api/webhooks/alerts",
        )

        _, payload = mock_post.call_args[0]
        assert payload["embeds"][0]["color"] == COLOR_WARNING_YELLOW

    @patch("telcopay_orchestration.notifications.discord.post_discord_webhook")
    def test_send_activity_card_formatting(self, mock_post):
        mock_post.return_value = True

        send_activity_card(
            title="Activity Scorecard",
            description="Day 1 completed.",
            fields=[{"name": "Raw", "value": "100k", "inline": True}],
            partition_date="2026-06-01",
            run_id="run-abcdef123456",
            webhook_url="https://discord.com/api/webhooks/activity",
        )

        mock_post.assert_called_once()
        url, payload = mock_post.call_args[0]
        assert url == "https://discord.com/api/webhooks/activity"
        embed = payload["embeds"][0]
        assert embed["color"] == COLOR_SUCCESS_GREEN
        assert embed["fields"][0]["name"] == "Execution Date"


class TestAlertSensorsAndCircuitBreaker:
    """Validates the Dagster run failure sensor and 5-Leg reconciliation circuit breaker."""

    @patch("telcopay_orchestration.sensors.alert_sensors.send_alert_card")
    def test_pipeline_failure_sensor_extracts_context(self, mock_send_alert):
        context = MagicMock()
        context.dagster_run.run_id = "run-fail-999"
        context.dagster_run.job_name = "telcopay_daily_partitioned_elt"
        context.dagster_run.tags = {"execution_date": "2026-06-01"}
        context.failure_event.message = "DB::Exception: Memory limit (total) exceeded"

        handle_pipeline_failure_alert(context)

        mock_send_alert.assert_called_once()
        kwargs = mock_send_alert.call_args[1]
        assert kwargs["severity"] == "CRITICAL"
        assert kwargs["run_id"] == "run-fail-999"
        assert kwargs["partition_date"] == "2026-06-01"

    @patch("telcopay_orchestration.assets.monitoring._query_ch_json")
    @patch("telcopay_orchestration.assets.monitoring.send_alert_card")
    def test_reconciliation_circuit_breaker_cancels_active_runs_on_critical_variance(
        self, mock_send_alert, mock_query
    ):
        mock_query.return_value = [
            {
                "settlement_date": "2026-06-03",
                "recon_status": "CRITICAL_VARIANCE",
                "variance_ledger_vs_gold_rev_idr": 0.0,
                "variance_gold_vs_biller_hpp_idr": 150000.0,
                "variance_ledger_vs_bank_cash_idr": 0.0,
                "variance_bank_vs_biller_topup_idr": 0.0,
                "audited_at": "2026-06-03 23:59:59",
            }
        ]
        context = MagicMock()
        mock_run = MagicMock()
        mock_run.run_id = "run-active-payout-001"
        context.instance.get_runs.return_value = [mock_run]

        res = evaluate_reconciliation_circuit_breaker(context)
        assert res.cursor == "2026-06-03:2026-06-03 23:59:59:150000.0:CRITICAL_VARIANCE"
        context.instance.report_run_canceled.assert_called_once()
        mock_send_alert.assert_called_once()

    @patch("telcopay_orchestration.assets.monitoring.execute_clickhouse_sql")
    @patch("telcopay_orchestration.assets.monitoring.send_alert_card")
    def test_quarantine_rate_under_threshold_passes(self, mock_send_alert, mock_exec):
        mock_exec.side_effect = ["10", "20", "100000"]
        context = MagicMock()
        context.has_partition_key = True
        context.partition_key = "2026-06-01"
        result = quarantine_rate_check.node_def.compute_fn.decorated_fn(context, MagicMock())
        assert result.passed is True
        assert result.severity == AssetCheckSeverity.WARN
        mock_send_alert.assert_not_called()

    @patch("telcopay_orchestration.assets.monitoring._query_ch_json")
    def test_revenue_integrity_check_passes_when_non_negative(self, mock_query):
        mock_query.return_value = [{"neg_inppn": 0, "neg_exppn": 0, "total_rows": 500}]
        context = MagicMock()
        context.has_partition_key = True
        context.partition_key = "2026-06-01"
        result = revenue_integrity_check.node_def.compute_fn.decorated_fn(context, MagicMock())
        assert result.passed is True

    @patch("telcopay_orchestration.assets.monitoring._query_ch_json")
    @patch("telcopay_orchestration.assets.monitoring.send_alert_card")
    def test_ods_to_gold_parity_check_sends_alert_on_mismatch(self, mock_send_alert, mock_query):
        mock_query.side_effect = [
            [{"cnt": 10, "rev": 105000.0}],
            [{"cnt": 9, "rev": 94500.0}],
        ]
        context = MagicMock()
        context.has_partition_key = True
        context.partition_key = "2026-06-04"
        context.run_id = "run-parity-mismatch-001"
        result = ods_to_gold_parity_check.node_def.compute_fn.decorated_fn(context, MagicMock())
        assert result.passed is False
        assert result.severity == AssetCheckSeverity.ERROR
        mock_send_alert.assert_called_once()
        kwargs = mock_send_alert.call_args[1]
        assert kwargs["severity"] == "CRITICAL"
        assert kwargs["partition_date"] == "2026-06-04"
        assert "6th-Leg Kappa Parity Breach" in kwargs["title"]

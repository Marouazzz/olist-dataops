"""Test pipeline monitoring and metrics export."""

import json
from unittest.mock import patch

from monitoring.export_metrics import export_metrics, main


def test_export_metrics(monkeypatch):
    """Verify that all five metrics are correctly generated."""

    # Configure a fake Pushgateway address
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://pushgateway:9091")

    # Simulate Pushgateway without sending real metrics
    with patch("monitoring.export_metrics.push_to_gateway") as mock_push:

        # Simulate a successful pipeline execution
        export_metrics(
            success_rate=100.0,
            failed_expectations=0,
            freshness_hours=1.5,
            pipeline_success=1,
            duration_seconds=80.0,
        )

        # Verify that metrics were sent exactly once
        mock_push.assert_called_once()

        # Retrieve the generated metrics
        registry = mock_push.call_args.kwargs["registry"]

        # Check each metric value
        assert registry.get_sample_value("dq_success_rate") == 100.0
        assert registry.get_sample_value("dq_failed_expectations") == 0
        assert registry.get_sample_value("data_freshness_hours") == 1.5
        assert registry.get_sample_value("pipeline_success") == 1
        assert registry.get_sample_value("pipeline_duration_seconds") == 80.0

def test_quality_gate_failure(monkeypatch, tmp_path):
    """Verify metrics when a data quality check fails."""

    # Create a temporary validation report
    report_path = tmp_path / "report.json"

    report = {
        "success_rate": 87.5,
        "failed_expectations": 1,
        "total_expectations": 8,
    }

    report_path.write_text(json.dumps(report), encoding="utf-8")

    # Simulate Airflow environment variables
    monkeypatch.setenv("DQ_REPORT_PATH", str(report_path))
    monkeypatch.setenv("PIPELINE_SUCCESS", "0")
    monkeypatch.setenv("PIPELINE_DURATION_SECONDS", "60.0")
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://pushgateway:9091")

    # Simulate PostgreSQL freshness and Pushgateway
    with (
        patch("monitoring.export_metrics.get_data_freshness", return_value=1.5),
        patch("monitoring.export_metrics.push_to_gateway") as mock_push,
    ):
        main()

        mock_push.assert_called_once()
        registry = mock_push.call_args.kwargs["registry"]

        # Verify all five metrics
        assert registry.get_sample_value("dq_success_rate") == 87.5
        assert registry.get_sample_value("dq_failed_expectations") == 1
        assert registry.get_sample_value("data_freshness_hours") == 1.5
        assert registry.get_sample_value("pipeline_success") == 0
        assert registry.get_sample_value("pipeline_duration_seconds") == 60.0

def test_pipeline_failure_without_report(monkeypatch, tmp_path):
    """Verify monitoring when validation never runs."""

    # Simulate a failed pipeline
    monkeypatch.setenv("PIPELINE_SUCCESS", "0")
    monkeypatch.setenv("PIPELINE_DURATION_SECONDS", "45.0")
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://pushgateway:9091")

    # Simulate a missing validation report
    monkeypatch.setenv("DQ_REPORT_PATH", str(tmp_path / "missing.json"))

    # Intercept metrics without contacting Pushgateway
    with patch("monitoring.export_metrics.push_to_gateway") as mock_push:
        main()

        mock_push.assert_called_once()
        registry = mock_push.call_args.kwargs["registry"]

        # Pipeline metrics must be available
        assert registry.get_sample_value("pipeline_success") == 0
        assert registry.get_sample_value("pipeline_duration_seconds") == 45.0

        # Quality metrics must be absent
        assert registry.get_sample_value("dq_success_rate") is None
        assert registry.get_sample_value("dq_failed_expectations") is None
        assert registry.get_sample_value("data_freshness_hours") is None      
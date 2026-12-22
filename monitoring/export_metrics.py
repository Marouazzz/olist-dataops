"""Export data quality metrics to Prometheus Pushgateway."""
import json
import os

import psycopg
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway


def export_metrics(
    success_rate,
    failed_expectations,
    freshness_hours,
    pipeline_success,
    duration_seconds,
):
    """Send data quality metrics to Prometheus Pushgateway."""

    # Create a registry to group our metrics
    registry = CollectorRegistry()

    # Percentage of successful quality checks
    success = Gauge(
        "dq_success_rate",
        "Percentage of successful data quality checks",
        registry=registry,
    )

    # Number of failed quality checks
    failures = Gauge(
        "dq_failed_expectations",
        "Number of failed data quality checks",
        registry=registry,
    )

    # Time elapsed since the last ingestion
    freshness = Gauge(
        "data_freshness_hours",
        "Hours since the last data ingestion",
        registry=registry,
    )
        # Assign actual values to each metric
    success.set(success_rate)
    failures.set(failed_expectations)
    freshness.set(freshness_hours)

    # Add pipeline metrics to the same registry
    add_pipeline_metrics(
        registry,
        pipeline_success,
        duration_seconds,
    )

    # Get Pushgateway address from environment variables
    gateway = os.environ["PUSHGATEWAY_URL"]

    # Send all registered metrics to Pushgateway
    push_to_gateway(
        gateway,
        job="olist_pipeline",
        registry=registry,
    )

def add_pipeline_metrics(registry, pipeline_success, duration_seconds):
    """Register pipeline execution metrics."""

    # Pipeline execution status: 1 for success, 0 for failure
    status = Gauge(
        "pipeline_success",
        "Pipeline execution status",
        registry=registry,
    )

    # Total pipeline execution time in seconds
    duration = Gauge(
        "pipeline_duration_seconds",
        "Pipeline execution duration in seconds",
        registry=registry,
    )

    # Assign actual execution values
    status.set(pipeline_success)
    duration.set(duration_seconds)

def get_data_freshness():
    """Calculate hours since the last data ingestion."""

    # Connect to PostgreSQL
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as conn, conn.cursor() as cur:
        # Convert elapsed seconds into hours
        cur.execute("""
                SELECT EXTRACT(
                    EPOCH FROM (NOW() - MAX(ingested_at))
                ) / 3600
                FROM staging.fct_orders
            """)

        result = cur.fetchone()[0]
        return float(result) if result is not None else None    
def main():
    """Export available quality and pipeline metrics."""

    # Read pipeline execution metrics
    pipeline_success = int(os.environ["PIPELINE_SUCCESS"])
    duration_seconds = float(os.environ["PIPELINE_DURATION_SECONDS"])

    # Locate the validation report
    report_path = os.environ["DQ_REPORT_PATH"]

    # Handle failures before data validation
    if not os.path.exists(report_path):
        print("Validation report unavailable")

        registry = CollectorRegistry()

        add_pipeline_metrics(
            registry,
            pipeline_success,
            duration_seconds,
        )

        push_to_gateway(
            os.environ["PUSHGATEWAY_URL"],
            job="olist_pipeline",
            registry=registry,
        )

        print("Pipeline metrics exported successfully")
        if pipeline_success == 1:
            raise RuntimeError("Missing validation report after successful publication")
        return

    # Read the validation report
    with open(report_path, encoding="utf-8") as file:
        report = json.load(file)

    # Calculate data freshness
    freshness_hours = get_data_freshness()

    if freshness_hours is None:
        raise ValueError("Data freshness is unavailable")

    # Export all five metrics
    export_metrics(
        success_rate=report["success_rate"],
        failed_expectations=report["failed_expectations"],
        freshness_hours=freshness_hours,
        pipeline_success=pipeline_success,
        duration_seconds=duration_seconds,
    )

    print("Metrics exported successfully")


if __name__ == "__main__":
    main()



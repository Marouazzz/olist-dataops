"""Export data quality metrics to Prometheus Pushgateway."""
import json
import os

import psycopg
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway


def export_metrics(success_rate, failed_expectations, freshness_hours):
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

    # Get Pushgateway address from environment variables
    gateway = os.environ["PUSHGATEWAY_URL"]

    # Send all registered metrics to Pushgateway
    push_to_gateway(
        gateway,
        job="olist_pipeline",
        registry=registry,
    )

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
    """Read quality results and export pipeline metrics."""

    # Read the validation report
    report_path = os.environ["DQ_REPORT_PATH"]

    with open(report_path, encoding="utf-8") as file:
        report = json.load(file)

    # Calculate data freshness
    freshness_hours = get_data_freshness()

    if freshness_hours is None:
        raise ValueError("Data freshness is unavailable")

    # Send metrics to Pushgateway
    export_metrics(
        success_rate=report["success_rate"],
        failed_expectations=report["failed_expectations"],
        freshness_hours=freshness_hours,
    )

    print("Metrics exported successfully")


if __name__ == "__main__":
    main()        
"""Orchestrate the Olist DataOps pipeline with Apache Airflow."""

from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Default configuration shared by pipeline tasks
default_args = {
    "owner": "hajar",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="olist_pipeline",
    description="Olist ingestion, transformation and quality pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["olist", "dataops"],
) as dag:

    # Task 1: Load CSV files into PostgreSQL raw
    ingest_olist = BashOperator(
        task_id="ingest_olist",
        bash_command="/usr/local/bin/python -m ingestion.load_olist",
        cwd="/app",
    )

    # Task 2: Transform data and write staging tables
    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command="/usr/local/bin/python -m spark_jobs.run_transformations",
        cwd="/app",
    )

    # Task 3: Execute Great Expectations quality checks
    validate_data = BashOperator(
        task_id="validate_data",
        bash_command="/usr/local/bin/python -m data_quality.validate",
        cwd="/app",
        retries=0,
        env={
            "DQ_REPORT_PATH": "/opt/airflow/report_{{ run_id }}.json",
        },
        append_env=True,
    )

    # Task 4: Publish validated data into marts
    publish_data = BashOperator(
        task_id="publish_data",
        bash_command="/usr/local/bin/python -m spark_jobs.publish",
        cwd="/app",
    )

    # Task 5: Export data quality metrics to Pushgateway
    export_metrics = BashOperator(
        task_id="export_metrics",
        bash_command="/usr/local/bin/python -m monitoring.export_metrics",
        cwd="/app",
        trigger_rule="all_done",
        env={
            "DQ_REPORT_PATH": "/opt/airflow/report_{{ run_id }}.json",
        },
        append_env=True,
    )

    

    # Define task dependencies
    ingest_olist >> spark_transform >> validate_data
    validate_data >> [publish_data, export_metrics]
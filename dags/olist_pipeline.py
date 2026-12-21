"""Orchestrate the Olist DataOps pipeline with Apache Airflow."""

from datetime import datetime, timedelta, timezone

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
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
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
    )

    # Task 4: Publish validated data into marts
    publish_data = BashOperator(
        task_id="publish_data",
        bash_command="/usr/local/bin/python -m spark_jobs.publish",
        cwd="/app",
    )

    # Define task dependencies
    ingest_olist >> spark_transform >> validate_data >> publish_data
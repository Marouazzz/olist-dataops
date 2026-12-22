"""Orchestrate the Olist DataOps pipeline with Apache Airflow."""

import os
import subprocess
from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def export_pipeline_metrics(**context):
    """Calculate pipeline execution metrics and export them."""

    # Get the current DAG execution
    dag_run = context["dag_run"]

    # Get the publication task
    publish_task = dag_run.get_task_instance(
        task_id="publish_data"
    )

    # Determine whether the pipeline succeeded
    pipeline_success = 1 if publish_task.state == "success" else 0

    # Calculate elapsed time since the pipeline started
    duration_seconds = (
        datetime.now(UTC) - dag_run.start_date
    ).total_seconds()

    # Display execution metrics in Airflow logs
    print(f"Pipeline success: {pipeline_success}")
    print(f"Pipeline duration: {duration_seconds:.2f} seconds")
        # Copy existing environment variables
    env = os.environ.copy()

    # Add pipeline execution metrics
    env["PIPELINE_SUCCESS"] = str(pipeline_success)
    env["PIPELINE_DURATION_SECONDS"] = str(duration_seconds)

    # Identify the report of the current DAG run
    env["DQ_REPORT_PATH"] = f"/opt/airflow/report_{dag_run.run_id}.json"

    # Execute the monitoring script
    subprocess.run(
        ["/usr/local/bin/python", "-m", "monitoring.export_metrics"],
        env=env,
        cwd="/app",
        check=True,
    )

    # Preserve the failed status of the pipeline
    if pipeline_success == 0:
        raise RuntimeError("Pipeline failed before metrics export")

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

    # Task 5: Calculate and export pipeline metrics
    export_metrics = PythonOperator(
        task_id="export_metrics",
        python_callable=export_pipeline_metrics,
        trigger_rule="all_done",
        retries=0,
    )

    # Define task dependencies
    ingest_olist >> spark_transform >> validate_data
    validate_data >> publish_data >> export_metrics
    

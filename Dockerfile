# Use Python 3.11 with Debian 12
FROM python:3.11-slim-bookworm

# Install Java 17 required by PySpark
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    rm -rf /var/lib/apt/lists/*

# Set the working directory inside the container
WORKDIR /app

# Copy and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install Airflow in an isolated Python environment
ARG AIRFLOW_VERSION=2.11.2

RUN python -m venv /opt/airflow-venv && \
    /opt/airflow-venv/bin/pip install --no-cache-dir \
    "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"

# Configure Airflow working directory
ENV AIRFLOW_HOME=/opt/airflow

RUN mkdir -p /opt/airflow

# Copy application source code into the Docker image
COPY ingestion/ /app/ingestion/
COPY spark_jobs/ /app/spark_jobs/
COPY data_quality/ /app/data_quality/
COPY dags/ /app/dags/
COPY monitoring/ /app/monitoring/

# Configure application paths
ENV PYTHONPATH=/app
ENV AIRFLOW__CORE__DAGS_FOLDER=/app/dags
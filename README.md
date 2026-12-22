# Olist DataOps

This daily Airflow pipeline turns nine Brazilian e-commerce CSV files into three PostgreSQL tables for analysis. If a quality check fails, publication stops and analysts keep access to the last validated data.

## Architecture

![Airflow orchestrates CSV ingestion, PySpark transformations and validation before publication. Grafana monitors each run and alerts Discord on failure.](docs/images/olist-architecture.png)

Python loads the source files into `raw`. PySpark cleans and joins the data in `staging`. After Great Expectations validates the results, the pipeline publishes `fct_orders`, `revenue_daily` and `customers` together in `marts`.

| Quality gate | What it checks | On failure |
| --- | --- | --- |
| Pull request | GitHub Actions runs Ruff and automated tests on reference data | Blocks the merge |
| Pipeline run | Great Expectations checks IDs, payments, relationships, row counts and freshness | Blocks publication |

## Run locally

Use Docker Desktop and PowerShell. From the repository root, place the nine original [Olist CSV files](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in `data/raw/`.

**1. Configure the environment.** Create the local settings file once.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Fill in the PostgreSQL settings and `DISCORD_WEBHOOK_URL` in `.env`. Keep this file private. Use a database name distinct from `airflow`, which stores orchestration metadata.

**2. Build the image and start PostgreSQL.**

```powershell
docker compose build app
```

```powershell
docker compose up -d --wait postgres
```

On a fresh installation, create the Airflow database once.

```powershell
docker compose exec postgres sh -c 'createdb -U "$POSTGRES_USER" airflow'
```

**3. Start the stack.**

```powershell
docker compose up -d
```

Once the webserver is running, create the first Airflow administrator and enter a password when prompted.

```powershell
docker compose exec airflow-webserver /opt/airflow-venv/bin/airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

**4. Run the pipeline.** Open [Airflow](http://localhost:8080), enable `olist_pipeline` and click **Trigger DAG**. In [Grafana](http://localhost:3000), open **Dashboards → Olist → Olist DataOps Monitoring**.

## Monitoring

After each run, the exporter sends metrics to [Pushgateway](http://localhost:9091). [Prometheus](http://localhost:9090) collects them and Grafana displays status, duration, quality score, failed checks, data freshness and time since the last push. Freshness measures time since ingestion because the source orders are historical.

The [alert rule](monitoring/alerting/rules.yml) checks `pipeline_success` every minute and routes failures to Discord. In a controlled test, raising the minimum order count above the actual 99,441 orders caused one of eight checks to fail. The score fell to 87.5% and Discord received an alert. Restoring the threshold and rerunning the pipeline brought the score back to 100%.

## Tests and releases

```powershell
docker compose run --rm app python -m pytest tests/ -v
```

On pushes to `main`, GitHub Actions publishes `ghcr.io/hajaryaz/olist-dataops` with the commit SHA and `latest` tags. Kubernetes deployment with Terraform, kind and Helm is planned separately.

**ENSAH · DevOps · Team 13** — Hajar (pipeline, CI and local monitoring) and Maroua (infrastructure and deployment).

# Olist DataOps

This daily Airflow pipeline turns nine Brazilian e-commerce CSV files into three PostgreSQL tables for analysis. If a quality check fails, publication stops and analysts keep access to the last validated data.

The platform runs on Kubernetes. Each push to `main` is tested, published and deployed automatically, and a version that does not start is rolled back.

## Architecture

![A push to main goes through the quality gate, image publication and Helm deployment to a kind cluster. In the cluster, Airflow runs the pipeline on PostgreSQL, and Prometheus and Grafana monitor it and alert Discord.](docs/images/olist-architecture.png)

**When the code changes**

1. A developer pushes to `main`.
2. The quality gate runs Ruff and the automated tests. If one fails, nothing is published or deployed.
3. GitHub Actions builds the Docker image and publishes it to GitHub Container Registry (GHCR).
4. The self-hosted runner, on the laptop that hosts the cluster, downloads the image and loads it into kind.
5. Helm updates the cluster. If the new version is not ready within 5 minutes, Helm restores the previous one.

**When the data changes**

6. Every day, Airflow loads the CSV files into `raw`, transforms them into `staging` with PySpark, and validates them with Great Expectations. Only valid data is published to `marts`.
7. After each run, successful or not, the pipeline sends its results to Pushgateway. Prometheus reads and stores them.
8. Grafana displays the results and alerts Discord when the pipeline fails.

Terraform creates the namespaces and the secrets once, before the first deployment.

### Three protections

| Protection | What it checks | On failure |
| --- | --- | --- |
| Quality gate (code) | Ruff and automated tests on reference data | No publication, no deployment |
| Great Expectations (data) | IDs, payments, relationships, row counts and freshness | `marts` keeps the last valid data |
| Helm (deployment) | The new version starts and answers | Automatic return to the previous version |

### Data model

The pipeline uses four of the nine `raw` tables to build three tables. They have the same structure in `staging` and `marts`.

```mermaid
flowchart LR
    subgraph raw["raw: exact copy of the CSV files"]
        orders
        rc["customers"]
        order_payments
        order_items
        other["5 other tables"]
    end
    subgraph staging["staging: cleaned and joined"]
        sf["fct_orders"]
        sr["revenue_daily"]
        sc["customers"]
    end
    gate{"8 quality checks"}
    subgraph marts["marts: validated"]
        mt["fct_orders<br/>revenue_daily<br/>customers"]
    end
    orders --> sf
    rc --> sf
    order_payments --> sf
    order_items --> sf
    sf --> sr
    sf --> sc
    staging --> gate
    gate -->|pass| marts
    gate -->|fail| stop["Publication blocked"]
```

| Table | One row per | Main columns |
| --- | --- | --- |
| `fct_orders` | order | `order_id`, `customer_id`, `order_status`, `order_purchase_timestamp`, `total_payment`, `total_price`, `total_freight`, `item_count`, `ingested_at` |
| `revenue_daily` | day | `order_date`, `total_orders`, `daily_revenue`, `avg_order_value`, `missing_payments` |
| `customers` | customer | `customer_unique_id`, `total_orders`, `total_spent`, `avg_order_value`, `first_purchase`, `last_purchase` |

`revenue_daily` and `customers` count delivered orders only.

### Repository structure

| Folder | Content |
| --- | --- |
| `ingestion/`, `spark_jobs/`, `data_quality/`, `dags/` | The pipeline |
| `infra/kind/`, `infra/terraform/` | The cluster, its namespaces and its secrets |
| `infra/helm/olist/` | PostgreSQL, Airflow and Pushgateway |
| `infra/helm/monitoring/` | Prometheus, Grafana, the dashboard and the alert |
| `.github/workflows/` | The quality gate and the automatic deployment |

## Run on Kubernetes

Use PowerShell with Docker Desktop, kind, kubectl, Terraform and Helm 4. Place the nine [Olist CSV files](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in `data/raw/`.

**1. Create the cluster.**

```powershell
kind create cluster --config infra/kind/cluster.yaml
```

**2. Create the namespaces and secrets.** Copy `terraform.tfvars.example` to `terraform.tfvars`, then set `postgres_password` and `discord_webhook_url`. Git ignores this file. Grafana does not start without the webhook.

```powershell
cd infra/terraform
Copy-Item terraform.tfvars.example terraform.tfvars
notepad terraform.tfvars
terraform init
terraform apply
cd ../..
```

**3. Build the image and install the platform.**

```powershell
docker build -t olist-dataops-app:local .
kind load docker-image olist-dataops-app:local --name olist
helm install olist infra/helm/olist -n olist
helm install monitoring infra/helm/monitoring -n monitoring
kubectl get pods -n olist -w
```

**4. Copy the data once Airflow shows `2/2`,** then create the administrator.

```powershell
$pod = (kubectl get pod -n olist -l app=airflow -o name) -replace "pod/", ""
kubectl cp data/raw "olist/${pod}:/app/data" -c scheduler
kubectl exec -it -n olist deploy/airflow -c webserver -- /opt/airflow-venv/bin/airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

**5. Open the tools.** Run each command in its own terminal.

```powershell
kubectl port-forward -n olist svc/airflow 8080:8080
kubectl port-forward -n monitoring svc/grafana 3000:3000
```

Enable `olist_pipeline` in [Airflow](http://localhost:8080), then open **Dashboards → Olist** in [Grafana](http://localhost:3000).

**6. Deploy automatically.** Register a [self-hosted runner](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/add-runners) with the label `olist` on the laptop, and only on a private repository. While it runs, each push to `main` is deployed. To see the versions and rollbacks:

```powershell
helm history olist -n olist
```

## Run locally with Docker Compose

This is the simplest way to develop the pipeline without Kubernetes. Use Docker Desktop and PowerShell. From the repository root, place the nine original [Olist CSV files](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in `data/raw/`.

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

Pull requests run the quality gate. Each push to `main` runs it again, publishes the image to GHCR with the commit SHA and `latest` tags, then deploys it to the cluster.

**ENSAH · DevOps · Team 13** — Hajar (pipeline, CI and local monitoring) and Maroua (infrastructure, deployment and monitoring on Kubernetes).

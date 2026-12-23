# Namespace for PostgreSQL and Airflow
resource "kubernetes_namespace_v1" "olist" {
  metadata {
    name = "olist"
  }
}

# Namespace for Prometheus, Pushgateway and Grafana
resource "kubernetes_namespace_v1" "monitoring" {
  metadata {
    name = "monitoring"
  }
}

# Database login, used by PostgreSQL and by the pipeline
resource "kubernetes_secret_v1" "postgres" {
  metadata {
    name      = "postgres-credentials"
    namespace = kubernetes_namespace_v1.olist.metadata[0].name
  }

  data = {
    POSTGRES_USER     = var.postgres_user
    POSTGRES_PASSWORD = var.postgres_password
    POSTGRES_DB       = var.postgres_db
  }
}

# Discord address, used by Grafana to send alerts
resource "kubernetes_secret_v1" "grafana" {
  metadata {
    name      = "grafana-discord"
    namespace = kubernetes_namespace_v1.monitoring.metadata[0].name
  }

  data = {
    DISCORD_WEBHOOK_URL = var.discord_webhook_url
  }
}

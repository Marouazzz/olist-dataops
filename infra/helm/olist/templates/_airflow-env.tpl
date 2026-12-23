{{/* Settings shared by the three Airflow containers */}}
{{- define "olist.airflowEnv" -}}
- name: POSTGRES_USER
  valueFrom:
    secretKeyRef:
      name: postgres-credentials
      key: POSTGRES_USER
- name: POSTGRES_PASSWORD
  valueFrom:
    secretKeyRef:
      name: postgres-credentials
      key: POSTGRES_PASSWORD
- name: POSTGRES_DB
  valueFrom:
    secretKeyRef:
      name: postgres-credentials
      key: POSTGRES_DB
- name: POSTGRES_HOST
  value: postgres
- name: POSTGRES_PORT
  value: "5432"
- name: AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
  value: postgresql+psycopg2://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@postgres:5432/airflow
- name: AIRFLOW__CORE__EXECUTOR
  value: LocalExecutor
- name: AIRFLOW__CORE__LOAD_EXAMPLES
  value: "false"
- name: AIRFLOW__CORE__DAGS_FOLDER
  value: /app/dags
- name: AIRFLOW__CORE__PARALLELISM
  value: "2"
- name: AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG
  value: "2"
- name: AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG
  value: "1"
- name: AIRFLOW__WEBSERVER__WORKERS
  value: "2"
- name: PUSHGATEWAY_URL
  value: http://pushgateway:9091
{{- end }}

#!/usr/bin/env bash
# Install the umbrella chart (MinIO, MLflow, Trino, Kafka, Spark RBAC, Airflow Postgres) and Airflow on GKE.
set -euo pipefail
source "$(dirname "$0")/env.sh"
K="kubectl --context $GKE_CTX"
cd "$ROOT"

title "Umbrella chart"
helm --kube-context "$GKE_CTX" upgrade --install data-engineer-twibot22 k8s/chart -n "$NS" --create-namespace \
  -f k8s/gke/values.yaml \
  --set spark.image="$REG/spark-jobs:latest" \
  --timeout 15m
$K -n "$NS" rollout status deploy/airflow-postgres --timeout 10m
$K -n "$NS" rollout status deploy/minio --timeout 10m

title "Airflow"
helm --kube-context "$GKE_CTX" upgrade --install airflow k8s/airflow/airflow-1.18.0.tgz -n "$NS" \
  -f k8s/airflow/values.yaml \
  -f <(cat <<VALUES
images:
  airflow:
    repository: $REG/twibot22-airflow
    tag: latest
    pullPolicy: Always
env:
- name: PYTHONPATH
  value: /opt/airflow/dags
- name: SPARK_IMAGE
  value: $REG/spark-jobs:latest
- name: SPARK_PULL_POLICY
  value: Always
- name: AIRFLOW_CONN_SPARK_K8S
  value: '{"conn_type": "spark", "host": "k8s://https://kubernetes.default.svc", "port": 443, "extra": {"deploy-mode": "cluster", "namespace": "$NS"}}'
VALUES
) --timeout 20m

$K -n "$NS" get pods

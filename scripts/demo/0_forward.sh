#!/usr/bin/env bash
# Port-forward every UI; each forward reconnects by itself if it drops. Ctrl+C stops all.
source "$(dirname "$0")/common.sh"

forward() {  # name svc local:remote...
  local name=$1 svc=$2; shift 2
  ( while true; do kubectl port-forward -n "$NS" "svc/$svc" "$@" >/dev/null 2>&1; sleep 2; done ) &
  printf '  %-9s -> %s\n' "$name" "$*"
}

trap 'kill 0' EXIT
title "Port-forwards"
forward MinIO    minio              9000:9000 9001:9001
forward MLflow   mlflow             5000:5000
forward Airflow  airflow-api-server 8081:8080
forward KafkaUI  kafka-ui           8082:8080
forward Trino    data-engineer-twibot22-trino 8080:8080
cat <<URLS

  MinIO console  http://localhost:9001   admin / admin123
  MLflow         http://localhost:5000
  Airflow        http://localhost:8081   admin / admin123
  Kafka UI       http://localhost:8082
  Trino UI       http://localhost:8080   (any username)

Keep this terminal open. Ctrl+C stops all forwards.
URLS
wait

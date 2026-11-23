#!/usr/bin/env bash
# Trigger the streaming pipeline: crawled -> Kafka -> Spark Streaming -> Bronze -> Silver -> Gold -> pt.
set -euo pipefail
source "$(dirname "$0")/common.sh"
DAG=twibot22_stream_pipeline

CHAIN="twibot22_stream_pipeline twibot22_silver_pipeline twibot22_gold_pipeline twibot22_to_pt_pipeline"

title "Checking that no earlier run is still going"
busy=""
for d in $CHAIN; do
  if airflow dags list-runs "$d" --state running -o plain 2>/dev/null | grep -q running; then busy="$busy $d"; fi
done
if [ -n "$busy" ]; then
  echo "Still running:$busy"
  echo "Wait for it to finish (Airflow UI), or mark that run failed, then rerun this script."
  exit 1
fi
echo "  none, good"

title "Removing topics from earlier runs (so Kafka UI shows only the live one)"
KT="kubectl exec -n $NS deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
OLD=$($KT --list | grep -E '^(users|tweets|edges)_[0-9]+$' || true)
for t in $OLD; do $KT --delete --topic "$t" && echo "  deleted $t"; done

title "Triggering $DAG"
for d in $CHAIN; do
  airflow dags unpause "$d" >/dev/null
done
airflow dags trigger "$DAG" >/dev/null
echo "Triggered. Watch: Airflow http://localhost:8081  |  Kafka UI http://localhost:8082 (Topics, refresh)"

title "Spark pods (Ctrl+C to stop watching; the pipeline keeps running)"
kubectl get pods -n "$NS" -w | grep --line-buffered -E "NAME|stream|bronze|silver|gold"

#!/usr/bin/env bash
# Copy data from the local Kind MinIO to GKE MinIO, plus the MLflow database (so the registered
# botrgcn model comes along). Both clusters must be up. Default buckets: crawled (pipeline input)
# and mlflow (model files). Everything (same as local): BUCKETS=all ./scripts/gke/4_data.sh
set -euo pipefail
source "$(dirname "$0")/env.sh"
BUCKETS=${BUCKETS:-crawled mlflow}

# Ports 9000/9100 must be free: a leftover port-forward there (e.g. to the wrong cluster) would make
# the copy compare a MinIO with itself and silently skip everything.
for port in 9000 9100; do
  if (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null; then
    echo "Port $port is already in use (leftover port-forward / 0_forward.sh?). Stop it first:"
    echo "  pkill -f 'kubectl port-forward'"
    exit 1
  fi
done

# Port-forwards drop during long transfers: keep them in reconnect loops.
trap 'kill 0' EXIT
( while true; do kubectl --context "$KIND_CTX" -n "$NS" port-forward svc/minio 9000:9000 >/dev/null 2>&1; sleep 1; done ) &
( while true; do kubectl --context "$GKE_CTX"  -n "$NS" port-forward svc/minio 9100:9000 >/dev/null 2>&1; sleep 1; done ) &
sleep 5

title "MinIO buckets Kind -> GKE: $BUCKETS"
${PYTHON:-python} "$(dirname "$0")/copy_buckets.py" http://localhost:9000 http://localhost:9100 $BUCKETS

title "MLflow database (model registry)"
TMP=$(mktemp -d)
KIND_POD=$(kubectl --context "$KIND_CTX" -n "$NS" get pod -l app=mlflow --field-selector=status.phase=Running -o name | head -1 | cut -d/ -f2)
GKE_POD=$(kubectl --context "$GKE_CTX" -n "$NS" get pod -l app=mlflow --field-selector=status.phase=Running -o name | head -1 | cut -d/ -f2)
kubectl --context "$KIND_CTX" -n "$NS" cp "$KIND_POD:/mlflow/mlflow.db" "$TMP/mlflow.db"
kubectl --context "$GKE_CTX"  -n "$NS" cp "$TMP/mlflow.db" "$GKE_POD:/mlflow/mlflow.db"
kubectl --context "$GKE_CTX"  -n "$NS" rollout restart deploy/mlflow
rm -rf "$TMP"
echo "Done. MLflow on GKE now has the botrgcn model; crawled data is ready for twibot22_stream_pipeline."

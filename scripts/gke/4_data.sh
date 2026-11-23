#!/usr/bin/env bash
# Copy data from the local Kind MinIO to GKE MinIO, plus the MLflow database (so the registered
# botrgcn model comes along). Both clusters must be up. Default buckets: crawled (pipeline input)
# and mlflow (model files). Add more: BUCKETS="crawled mlflow gold" ./scripts/gke/4_data.sh
set -euo pipefail
source "$(dirname "$0")/env.sh"
BUCKETS=${BUCKETS:-crawled mlflow}

MC=$HOME/.local/bin/mc
if [ ! -x "$MC" ]; then
  mkdir -p "$(dirname "$MC")"
  curl -fsSL https://dl.min.io/client/mc/release/linux-amd64/mc -o "$MC" && chmod +x "$MC"
fi

trap 'kill $(jobs -p) 2>/dev/null' EXIT
kubectl --context "$KIND_CTX" -n "$NS" port-forward svc/minio 9000:9000 >/dev/null 2>&1 &
kubectl --context "$GKE_CTX"  -n "$NS" port-forward svc/minio 9100:9000 >/dev/null 2>&1 &
sleep 5
"$MC" alias set kind http://localhost:9000 admin admin123 >/dev/null
"$MC" alias set gke  http://localhost:9100 admin admin123 >/dev/null

for b in $BUCKETS; do
  title "MinIO bucket $b: Kind -> GKE"
  "$MC" mb --ignore-existing "gke/$b"
  "$MC" mirror --overwrite "kind/$b" "gke/$b"
done

title "MLflow database (model registry)"
TMP=$(mktemp -d)
KIND_POD=$(kubectl --context "$KIND_CTX" -n "$NS" get pod -l app=mlflow -o name | head -1 | cut -d/ -f2)
GKE_POD=$(kubectl --context "$GKE_CTX" -n "$NS" get pod -l app=mlflow -o name | head -1 | cut -d/ -f2)
kubectl --context "$KIND_CTX" -n "$NS" cp "$KIND_POD:/mlflow/mlflow.db" "$TMP/mlflow.db"
kubectl --context "$GKE_CTX"  -n "$NS" cp "$TMP/mlflow.db" "$GKE_POD:/mlflow/mlflow.db"
kubectl --context "$GKE_CTX"  -n "$NS" rollout restart deploy/mlflow
rm -rf "$TMP"
echo "Done. MLflow on GKE now has the botrgcn model; crawled data is ready for twibot22_stream_pipeline."

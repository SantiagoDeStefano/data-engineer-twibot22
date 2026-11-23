#!/usr/bin/env bash
# Push the locally built images (spark-jobs, twibot22-airflow) to Artifact Registry.
set -euo pipefail
source "$(dirname "$0")/env.sh"

gcloud auth configure-docker "$REGION-docker.pkg.dev" --quiet
for img in spark-jobs twibot22-airflow; do
  title "Pushing $img -> $REG/$img:latest"
  docker tag "$img:latest" "$REG/$img:latest"
  docker push "$REG/$img:latest"
done

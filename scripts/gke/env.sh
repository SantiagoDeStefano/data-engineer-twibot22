# Shared settings for the GKE scripts (sourced). Usage: PROJECT=<your-project-id> ./scripts/gke/1_cluster.sh
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
: "${PROJECT:?set PROJECT=<gcp project id>}"
REGION=${REGION:-asia-southeast1}          # Singapore, closest to Vietnam
ZONE=${ZONE:-asia-southeast1-a}
CLUSTER=${CLUSTER:-twibot22}
REPO=twibot22
REG=$REGION-docker.pkg.dev/$PROJECT/$REPO
NS=bigdata
GKE_CTX=gke_${PROJECT}_${ZONE}_${CLUSTER}
KIND_CTX=kind-data-engineer-twibot22
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
title() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }

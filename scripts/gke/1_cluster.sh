#!/usr/bin/env bash
# Create the GKE cluster + Artifact Registry repo, and point kubectl at the new cluster.
set -euo pipefail
source "$(dirname "$0")/env.sh"

title "Project $PROJECT: enabling APIs"
gcloud config set project "$PROJECT"
gcloud services enable container.googleapis.com artifactregistry.googleapis.com

title "Artifact Registry repo $REPO ($REGION)"
gcloud artifacts repositories describe "$REPO" --location "$REGION" >/dev/null 2>&1 \
  || gcloud artifacts repositories create "$REPO" --repository-format=docker --location "$REGION"

title "GKE cluster $CLUSTER ($ZONE, 3 x e2-standard-4) - takes ~5-10 min"
gcloud container clusters describe "$CLUSTER" --zone "$ZONE" >/dev/null 2>&1 \
  || gcloud container clusters create "$CLUSTER" --zone "$ZONE" \
       --num-nodes 3 --machine-type e2-standard-4 \
       --disk-type pd-balanced --disk-size 50 --release-channel regular

gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE"
kubectl get nodes
echo "kubectl now points at GKE ($GKE_CTX). Back to Kind: kubectl config use-context $KIND_CTX"

#!/usr/bin/env bash
# Train BotRGCN on the TwiBot-22 tensors (gold/pt) and register it in MLflow. Needs 0_forward.sh running.
set -euo pipefail
source "$(dirname "$0")/common.sh"
title "Training BotRGCN (TwiBot-22) -> MLflow"
cd "$ROOT/training"
OFFLINE=${OFFLINE:-1} $PY train.py "${1:-42}"   # OFFLINE=0 to re-sync tensors from MinIO
echo "See the run and the registered model 'botrgcn' at http://localhost:5000"

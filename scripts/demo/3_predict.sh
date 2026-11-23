#!/usr/bin/env bash
# Score the crawled users with the registered BotRGCN -> gold-delta/predictions. Needs 0_forward.sh running.
set -euo pipefail
source "$(dirname "$0")/common.sh"
title "Predicting crawled users with BotRGCN (MLflow: botrgcn/${1:-latest})"
cd "$ROOT/training"
$PY predict.py "${1:-latest}"

#!/usr/bin/env bash
# Run the 5V profile on the LOCAL Kind cluster (in-cluster MinIO, full TwiBot-22). Takes a while (full scans).
#   ./scripts/five_v.sh            -> prints tables, saves ./five_v.md
set -euo pipefail
CTX=kind-data-engineer-twibot22
NS=bigdata
POD=$(kubectl --context $CTX -n $NS get pod -l app=spark-submitter --field-selector=status.phase=Running -o name | head -1 | cut -d/ -f2)
kubectl --context $CTX -n $NS cp "$(dirname "$0")/five_v.py" "$POD:/tmp/five_v.py"
kubectl --context $CTX -n $NS exec "$POD" -- env PYTHONPATH=/opt/spark/work-dir PYSPARK_PYTHON=python3 \
  /opt/spark/bin/spark-submit --master "local[${CORES:-4}]" --driver-memory "${DRIVER_MEM:-8g}" \
  --conf spark.sql.shuffle.partitions=64 --conf spark.local.dir=/tmp/spark \
  /tmp/five_v.py
kubectl --context $CTX -n $NS cp "$POD:/tmp/five_v.md" ./five_v.md
echo "saved ./five_v.md"

#!/usr/bin/env bash
# One-factor-at-a-time resource experiment on one heavy stage (edge_stage.py), on the CURRENT kubectl context.
# Baseline: 2 executors x 2 cores x 4g, 200 shuffle partitions. Each run changes one parameter.
# Results -> ./resource_scaling.csv   (config, executors, cores, memory, partitions, seconds)
#   ./scripts/bench/resource_scaling.sh          REPEAT=2 ./scripts/bench/resource_scaling.sh
set -euo pipefail
NS=bigdata
REPEAT=${REPEAT:-1}
DIR=$(dirname "$0")
POD=$(kubectl -n $NS get pod -l app=spark-submitter --field-selector=status.phase=Running -o name | head -1 | cut -d/ -f2)
IMAGE=$(kubectl -n $NS get pod "$POD" -o jsonpath='{.spec.containers[0].image}')
PULL=$(kubectl -n $NS get pod "$POD" -o jsonpath='{.spec.containers[0].imagePullPolicy}')
POD_IP=$(kubectl -n $NS get pod "$POD" -o jsonpath='{.status.podIP}')
kubectl -n $NS cp "$DIR/edge_stage.py" "$POD:/tmp/edge_stage.py"
OUT=./resource_scaling.csv
[ -f $OUT ] || echo "config,executors,cores,memory,partitions,run,seconds" > $OUT

run() {  # label executors cores memory partitions
  local label=$1 e=$2 c=$3 m=$4 p=$5
  for r in $(seq 1 "$REPEAT"); do
    echo "== $label (executors=$e cores=$c memory=$m partitions=$p) run $r"
    secs=$(kubectl -n $NS exec "$POD" -- env PYTHONPATH=/opt/spark/work-dir PYSPARK_PYTHON=python3 \
      /opt/spark/bin/spark-submit --master k8s://https://kubernetes.default.svc --deploy-mode client \
      --name "bench-$e-$c-$m-$p" \
      --conf spark.driver.host="$POD_IP" --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 \
      --driver-memory 2g \
      --conf spark.executor.instances="$e" --conf spark.executor.cores="$c" --conf spark.executor.memory="$m" \
      --conf spark.kubernetes.executor.request.cores="$(awk "BEGIN{print $c*0.5}")" \
      --conf spark.sql.shuffle.partitions="$p" \
      --conf spark.sql.adaptive.enabled=false --conf spark.sql.autoBroadcastJoinThreshold=-1 \
      --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
      --conf spark.scheduler.maxRegisteredResourcesWaitingTime=300s \
      --conf spark.kubernetes.namespace=$NS \
      --conf spark.kubernetes.authenticate.serviceAccountName=spark \
      --conf spark.kubernetes.container.image="$IMAGE" \
      --conf spark.kubernetes.container.image.pullPolicy="$PULL" \
      --conf spark.kubernetes.executor.deleteOnTermination=true \
      /tmp/edge_stage.py 2>/dev/null | grep -o 'BENCH_SECONDS=[0-9.]*' | cut -d= -f2)
    echo "   -> ${secs}s"
    echo "$label,$e,$c,$m,$p,$r,$secs" >> $OUT
  done
}

run baseline        2 2 4g 200
run executors=1     1 2 4g 200
run executors=4     4 2 4g 200
run cores=1         2 1 4g 200
run cores=3         2 3 4g 200
run memory=2g       2 2 2g 200
run memory=8g       2 2 8g 200
run partitions=50   2 2 4g 50
run partitions=800  2 2 4g 800
echo "done -> $OUT"

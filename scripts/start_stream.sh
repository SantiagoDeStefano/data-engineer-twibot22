#!/usr/bin/env bash
# Start the always-on Structured Streaming job (Kafka -> bronze-delta/tweet_stream + gold-delta/stream_features).
# Stop it:  kubectl delete pod -n bigdata -l spark-app-name=twibot22-stream-ingest
set -euo pipefail
NS=bigdata
kubectl exec -n "$NS" deploy/spark-submitter -- /opt/spark/bin/spark-submit \
  --master k8s://https://kubernetes.default.svc:443 \
  --deploy-mode cluster \
  --name twibot22-stream-ingest \
  --conf spark.kubernetes.namespace=$NS \
  --conf spark.kubernetes.container.image=spark-jobs:latest \
  --conf spark.kubernetes.container.image.pullPolicy=Never \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.submission.waitAppCompletion=false \
  --conf spark.executor.instances=1 \
  --conf spark.pyspark.python=python3.12 \
  --conf spark.pyspark.driver.python=python3.12 \
  --conf spark.kubernetes.driverEnv.PYSPARK_PYTHON=python3.12 \
  --conf spark.executorEnv.PYSPARK_PYTHON=python3.12 \
  --conf spark.kubernetes.driverEnv.MINIO_ENDPOINT=http://minio.$NS.svc:9000 \
  --conf spark.kubernetes.driver.secretKeyRef.MINIO_ACCESS_KEY=minio-creds:MINIO_ROOT_USER \
  --conf spark.kubernetes.driver.secretKeyRef.MINIO_SECRET_KEY=minio-creds:MINIO_ROOT_PASSWORD \
  --driver-memory 1g --executor-memory 1g --executor-cores 1 \
  local:///opt/spark/work-dir/jobs/stream_jobs/stream_ingest_job.py
echo "Submitted. Watch: kubectl get pods -n $NS | grep stream-ingest"

"""Shared SparkSubmitOperator factory: runs a job from the spark-jobs image as driver/executor pods on K8s."""
import os
from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

NAMESPACE = "bigdata"
# Kind defaults; on GKE the Airflow chart sets these env vars to the Artifact Registry image.
IMAGE = os.environ.get("SPARK_IMAGE", "spark-jobs:latest")
PULL_POLICY = os.environ.get("SPARK_PULL_POLICY", "Never")
JOBS_PATH = "local:///opt/spark/work-dir/jobs"
PYTHON = "python3.12"

SPARK_CONF = {
  "spark.kubernetes.namespace": NAMESPACE,
  "spark.kubernetes.container.image": IMAGE,
  "spark.kubernetes.container.image.pullPolicy": PULL_POLICY,
  "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
  "spark.executor.instances": "1",
  "spark.pyspark.python": PYTHON,
  "spark.pyspark.driver.python": PYTHON,
  "spark.kubernetes.driverEnv.PYSPARK_PYTHON": PYTHON,
  "spark.executorEnv.PYSPARK_PYTHON": PYTHON,
  "spark.kubernetes.driverEnv.MINIO_ENDPOINT": f"http://minio.{NAMESPACE}.svc:9000",
  "spark.kubernetes.driver.secretKeyRef.MINIO_ACCESS_KEY": "minio-creds:MINIO_ROOT_USER",
  "spark.kubernetes.driver.secretKeyRef.MINIO_SECRET_KEY": "minio-creds:MINIO_ROOT_PASSWORD",
}


def create_task(layer: str, name: str, python: str = PYTHON, driver_memory: str = "1g",
                executor_memory: str = "1g", executor_instances: int = 1) -> SparkSubmitOperator:
  """layer: bronze|silver|gold; name: a job name or "validate".
  python: interpreter for driver/executors. python3 (3.8) has torch/numpy/pandas; python3.12 has none."""
  is_validation = name == "validate"
  task_id = f"validate_{layer}" if is_validation else f"{layer}_{name}_job"
  application = f"validate_{layer}_job.py" if is_validation else f"{layer}_{name}_job.py"

  return SparkSubmitOperator(
    task_id=task_id,
    conn_id="spark_k8s",
    application=f"{JOBS_PATH}/{layer}_jobs/{application}",
    name=f"twibot22-{layer}-{name}",
    deploy_mode="cluster",
    executor_cores=1,
    executor_memory=executor_memory,
    driver_memory=driver_memory,
    conf={
      **SPARK_CONF,
      "spark.executor.instances": str(executor_instances),
      "spark.pyspark.python": python,
      "spark.pyspark.driver.python": python,
      "spark.kubernetes.driverEnv.PYSPARK_PYTHON": python,
      "spark.executorEnv.PYSPARK_PYTHON": python,
    },
    retries=2,  # jobs overwrite their output, so a retry is safe
    retry_delay=timedelta(minutes=1),
  )

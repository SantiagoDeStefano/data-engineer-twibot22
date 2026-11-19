"""Shared SparkSubmitOperator factory: runs a job from the spark-jobs image as driver/executor pods on K8s."""
from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

NAMESPACE = "bigdata"
IMAGE = "spark-jobs:latest"
JOBS_PATH = "local:///opt/spark/work-dir/jobs"
PYTHON = "python3.12"

SPARK_CONF = {
  "spark.kubernetes.namespace": NAMESPACE,
  "spark.kubernetes.container.image": IMAGE,
  "spark.kubernetes.container.image.pullPolicy": "Never",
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


def create_task(layer: str, name: str) -> SparkSubmitOperator:
  """layer: bronze|silver|gold; name: a job name or "validate"."""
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
    executor_memory="1g",
    driver_memory="1g",
    conf=SPARK_CONF,
    retries=2,  # jobs overwrite their output, so a retry is safe
    retry_delay=timedelta(minutes=1),
  )

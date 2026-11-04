from airflow.sdk import dag
from airflow.providers.apache.spark.operators.spark_submit import (
  SparkSubmitOperator,
)
from airflow.providers.standard.operators.trigger_dagrun import (
  TriggerDagRunOperator,
)
from pendulum import datetime

SPARK_CONF = {
  "spark.driver.host": "airflow-scheduler",
  "spark.driver.bindAddress": "0.0.0.0",
  "spark.pyspark.python": "python3.12",
  "spark.pyspark.driver.python": "python3.12",
}

JOBS_PATH = "/opt/airflow/project/jobs/bronze_jobs"

def create_bronze_task(name: str) -> SparkSubmitOperator:
  is_validation = name == "validate"

  task_id = (
    "validate_bronze"
    if is_validation
    else f"bronze_{name}_job"
  )

  application = (
    "validate_bronze_job.py"
    if is_validation
    else f"bronze_{name}_job.py"
  )

  return SparkSubmitOperator(
    task_id=task_id,
    conn_id="spark_default",
    application=f"{JOBS_PATH}/{application}",
    name=f"twibot22-bronze-{name}",
    deploy_mode="client",
    total_executor_cores=1,
    executor_cores=1,
    executor_memory="1g",
    driver_memory="1g",
    conf=SPARK_CONF,
    retries=0,
  )

@dag(
    dag_id="twibot22_bronze_pipeline",
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["twibot22", "bronze", "ggdrive"],
)
def bronze_pipeline():
  edge = create_bronze_task("edge")
  tweet = create_bronze_task("tweet")
  user = create_bronze_task("user")
  validate = create_bronze_task("validate")

  trigger_silver = TriggerDagRunOperator(
    task_id = "trigger_silver_pipeline",
    trigger_dag_id = "twibot22_silver_pipeline",
    wait_for_completion = False,
    retries = 0,
  )

  edge >> tweet >> user >> validate >> trigger_silver

bronze_pipeline()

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

JOBS_PATH = "/opt/airflow/project/jobs/gold_jobs"

def create_gold_task(name: str) -> SparkSubmitOperator:
  is_validation = name == "validate"

  task_id = (
    "validate_gold"
    if is_validation
    else f"gold_{name}_job"
  )

  application = (
    "validate_gold_job.py"
    if is_validation
    else f"gold_{name}_job.py"
  )

  return SparkSubmitOperator(
    task_id=task_id,
    conn_id="spark_default",
    application=f"{JOBS_PATH}/{application}",
    name=f"twibot22-gold-{name}",
    deploy_mode="client",
    total_executor_cores=1,
    executor_cores=1,
    executor_memory="1g",
    driver_memory="1g",
    conf=SPARK_CONF,
    retries=0,
  )

@dag(
    dag_id="twibot22_gold_pipeline",
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["twibot22", "gold", "ggdrive"],
)
def gold_pipeline():
  user = create_gold_task("user")
  text = create_gold_task("text")
  edge = create_gold_task("edge")
  validate = create_gold_task("validate")

  user >> text >> edge >> validate 

gold_pipeline()
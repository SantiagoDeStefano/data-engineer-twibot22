from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import (
  TriggerDagRunOperator,
)
from pendulum import datetime

from spark_k8s import create_task

@dag(
    dag_id="twibot22_bronze_pipeline",
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["twibot22", "bronze", "k8s"],
)
def bronze_pipeline():
  edge = create_task("bronze", "edge")
  tweet = create_task("bronze", "tweet")
  user = create_task("bronze", "user")
  validate = create_task("bronze", "validate")

  trigger_silver = TriggerDagRunOperator(
    task_id = "trigger_silver_pipeline",
    trigger_dag_id = "twibot22_silver_pipeline",
    wait_for_completion = False,
    retries = 0,
  )

  edge >> tweet >> user >> validate >> trigger_silver

bronze_pipeline()

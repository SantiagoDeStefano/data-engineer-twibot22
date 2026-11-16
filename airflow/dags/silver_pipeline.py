from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import (
  TriggerDagRunOperator,
)
from pendulum import datetime

from spark_k8s import create_task

@dag(
    dag_id="twibot22_silver_pipeline",
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["twibot22", "silver", "k8s"],
)
def silver_pipeline():
  edge = create_task("silver", "edge")
  tweet = create_task("silver", "tweet")
  user = create_task("silver", "user")
  validate = create_task("silver", "validate")

  trigger_gold = TriggerDagRunOperator(
    task_id = "trigger_gold_pipeline",
    trigger_dag_id = "twibot22_gold_pipeline",
    wait_for_completion = False,
    retries = 0,
  )

  edge >> tweet >> user >> validate >> trigger_gold

silver_pipeline()
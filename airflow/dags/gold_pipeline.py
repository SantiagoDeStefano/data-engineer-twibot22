from airflow.sdk import dag
from pendulum import datetime

from spark_k8s import create_task

@dag(
    dag_id="twibot22_gold_pipeline",
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["twibot22", "gold", "k8s"],
)
def gold_pipeline():
  user = create_task("gold", "user")
  text = create_task("gold", "text")
  edge = create_task("gold", "edge")
  validate = create_task("gold", "validate")

  user >> text >> edge >> validate 

gold_pipeline()
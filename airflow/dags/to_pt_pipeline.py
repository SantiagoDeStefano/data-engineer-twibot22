from airflow.sdk import dag
from pendulum import datetime

from spark_k8s import create_task


@dag(
  dag_id="twibot22_to_pt_pipeline",
  start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  max_active_tasks=1,
  is_paused_upon_creation=True,
  tags=["crawled", "gold", "pytorch"],
)
def to_pt_pipeline():
  # python3 (3.8): the only interpreter in spark-jobs with torch/numpy/pandas
  create_task("gold", "to_pt", python="python3")

to_pt_pipeline()

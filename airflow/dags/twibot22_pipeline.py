from airflow.sdk import dag
from pendulum import datetime

from spark_k8s import create_task

# Full TwiBot-22 (~100 GB): bigger driver/executors than the crawled jobs. Fits e2-standard-4 nodes.
BIG = dict(driver_memory="4g", executor_memory="4g", executor_instances=2)


@dag(
  dag_id="twibot22_training_data_pipeline",
  start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  max_active_tasks=1,
  is_paused_upon_creation=True,
  tags=["twibot22", "gold", "pytorch"],
)
def twibot22_pipeline():
  to_delta = create_task("twibot22", "to_delta", **BIG)
  # python3 (3.8): the only interpreter in spark-jobs with torch/numpy/pandas
  to_pt = create_task("twibot22", "to_pt", python="python3", **BIG)
  to_delta >> to_pt

twibot22_pipeline()

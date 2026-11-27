from airflow.sdk import dag
from pendulum import datetime

from spark_k8s import create_task


@dag(
  dag_id="twibot22_training_to_pt_pipeline",
  start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  is_paused_upon_creation=True,
  tags=["twibot22", "gold", "pytorch"],
)
def twibot22_training_to_pt_pipeline():
  # Full TwiBot-22 gold -> gold/pt training tensors (~3h one-off run). python3 (3.8) has torch/numpy.
  create_task("twibot22", "to_pt", python="python3",
              driver_memory="4g", executor_memory="4g", executor_instances=2)

twibot22_training_to_pt_pipeline()

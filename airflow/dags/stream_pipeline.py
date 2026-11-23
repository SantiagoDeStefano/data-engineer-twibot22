from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import (
  TriggerDagRunOperator,
)
from pendulum import datetime

from spark_k8s import create_task

# Streaming ingestion demo (run once): crawled data -> Kafka -> Spark Structured Streaming -> Bronze,
# then the usual Silver -> Gold -> to_pt chain. Replaces the batch Bronze DAG as the way data enters.
@dag(
  dag_id="twibot22_stream_pipeline",
  start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  max_active_tasks=1,
  is_paused_upon_creation=True,
  tags=["twibot22", "stream", "kafka"],
)
def stream_pipeline():
  replay = create_task("stream", "replay")
  ingest = create_task("stream", "ingest")
  validate = create_task("bronze", "validate")

  trigger_silver = TriggerDagRunOperator(
    task_id="trigger_silver_pipeline",
    trigger_dag_id="twibot22_silver_pipeline",
    wait_for_completion=False,
    retries=0,
  )

  replay >> ingest >> validate >> trigger_silver

stream_pipeline()

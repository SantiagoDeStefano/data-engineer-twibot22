from airflow.sdk import dag
from pendulum import datetime

from spark_k8s import create_task

# Replays crawled tweets into Kafka (topic "tweets") as a live feed.
# The consumer (stream_ingest_job) runs continuously outside Airflow: scripts/start_stream.sh
@dag(
  dag_id="twibot22_stream_replay",
  start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  is_paused_upon_creation=True,
  tags=["twibot22", "stream", "kafka"],
)
def stream_replay():
  create_task("stream", "replay")

stream_replay()

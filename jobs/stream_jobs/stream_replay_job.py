import os

from config.spark_config import create_spark
from stream.replay import replay

USERS_PER_BATCH = int(os.environ.get("REPLAY_USERS_PER_BATCH", "25"))
INTERVAL_S = float(os.environ.get("REPLAY_INTERVAL_S", "2"))

def main():
  spark = create_spark("stream_replay_job")

  try:
    run_id = replay(spark, USERS_PER_BATCH, INTERVAL_S)

    print(f"Stream replay job completed successfully: run {run_id}.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

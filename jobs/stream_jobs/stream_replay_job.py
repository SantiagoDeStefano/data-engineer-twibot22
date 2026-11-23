import os

from config.spark_config import create_spark
from stream.replay import read_tweets, replay, to_batches

BATCH_SIZE = int(os.environ.get("REPLAY_BATCH_SIZE", "200"))
INTERVAL_S = float(os.environ.get("REPLAY_INTERVAL_S", "5"))

def main():
  spark = create_spark("stream_replay_job")

  try:
    n = replay(to_batches(read_tweets(spark), BATCH_SIZE), INTERVAL_S)

    print(f"Stream replay job completed successfully: {n} batches.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

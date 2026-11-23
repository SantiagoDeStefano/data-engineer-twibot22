"""Producer: replay crawled tweets into Kafka in created_at order, a small batch at a time.

Simulates a live X feed from the crawled data (Silver tweets), so the streaming job has
real-looking, continuously arriving input.
"""
import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config.spark_config import KAFKA_BOOTSTRAP, SILVER, TWEET_TOPIC


def read_tweets(spark: SparkSession) -> DataFrame:
  return spark.read.format("delta").load(f"{SILVER}/tweet")


def to_batches(tweets: DataFrame, batch_size: int) -> DataFrame:
  """key = author_id, value = the full tweet as JSON, batch = position in time order // batch_size."""
  order = Window.orderBy(F.to_timestamp("created_at"), "id")
  return (
    tweets
    .withColumn("batch", F.floor((F.row_number().over(order) - 1) / batch_size))
    .select(
      "batch",
      F.col("author_id").cast("string").alias("key"),
      F.to_json(F.struct(*[F.col(c) for c in tweets.columns])).alias("value"),
    )
  )


def replay(batches: DataFrame, interval_s: float) -> int:
  batches = batches.cache()
  n_batches = batches.agg(F.max("batch")).first()[0]
  n_batches = 0 if n_batches is None else int(n_batches) + 1

  for b in range(n_batches):
    (
      batches.filter(F.col("batch") == b)
      .select("key", "value")
      .write
      .format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
      .option("topic", TWEET_TOPIC)
      .save()
    )
    print(f"replay: sent batch {b + 1}/{n_batches}")
    time.sleep(interval_s)

  batches.unpersist()
  return n_batches

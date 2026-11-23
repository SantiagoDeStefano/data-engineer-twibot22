"""Producer: replay the crawled data into Kafka user by user, as a live crawler would deliver it.

Each batch = a few users, sent with their tweets and outgoing edges to three topics
(users_<run>, tweets_<run>, edges_<run>). A fresh run id per demo run keeps runs separate.
"""
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from bronze.edge import read_edges
from bronze.tweet import read_tweets
from bronze.user import read_users
from config.spark_config import BRONZE, KAFKA_BOOTSTRAP

RUN_ID_PATH = f"{BRONZE}/_stream/run_id"


def topic(name: str, run_id: str) -> str:
  return f"{name}_{run_id}"


def new_run_id(spark: SparkSession) -> str:
  run_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
  spark.createDataFrame([(run_id,)], ["value"]).coalesce(1).write.mode("overwrite").text(RUN_ID_PATH)
  return run_id


def as_messages(df: DataFrame) -> DataFrame:
  """key = a unique message id. Spark's Kafka sink is at-least-once (a retried task re-sends
  its rows), so the consumer drops repeated keys to land each source row exactly once."""
  return df.select(
    "batch",
    F.monotonically_increasing_id().cast("string").alias("key"),
    F.to_json(F.struct(*[F.col(c) for c in df.columns if c != "batch"])).alias("value"),
  )


def plan_batches(spark: SparkSession, users_per_batch: int) -> dict[str, DataFrame]:
  """Assign each user a batch number; their tweets and outgoing edges ride in the same batch."""
  users = read_users(spark)
  order = Window.orderBy("id")
  batch_of = users.select(
    "id", F.floor((F.row_number().over(order) - 1) / users_per_batch).alias("batch"))
  last = batch_of.agg(F.max("batch")).first()[0] or 0

  def attach(df: DataFrame, col: str) -> DataFrame:
    # Rows whose owner is not a crawled user go in the last batch.
    return (df.join(batch_of.withColumnRenamed("id", col), col, "left")
              .withColumn("batch", F.coalesce("batch", F.lit(last))))

  return {
    "users": as_messages(users.join(batch_of, "id")),
    "tweets": as_messages(attach(read_tweets(spark), "user_id")),
    "edges": as_messages(attach(read_edges(spark), "source_id")),
  }


def replay(spark: SparkSession, users_per_batch: int, interval_s: float) -> str:
  run_id = new_run_id(spark)
  # Materialize once (localCheckpoint) so message ids stay fixed across the per-batch writes.
  messages = {k: v.localCheckpoint() for k, v in plan_batches(spark, users_per_batch).items()}
  n_batches = int(messages["users"].agg(F.max("batch")).first()[0]) + 1

  for b in range(n_batches):
    for name, df in messages.items():
      (
        df.filter(F.col("batch") == b).select("key", "value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic(name, run_id))
        .save()
      )
    print(f"replay {run_id}: sent batch {b + 1}/{n_batches}")
    time.sleep(interval_s)

  return run_id

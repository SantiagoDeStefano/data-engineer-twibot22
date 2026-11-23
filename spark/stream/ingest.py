"""Consumer: Spark Structured Streaming from Kafka, in micro-batches.

1. Raw tweets  -> bronze-delta/tweet_stream   (streaming ingestion, append)
2. Per-user 1h tumbling windows -> gold-delta/stream_features (tweets, retweet/reply ratio)

The graph model needs the whole graph, so scoring stays batch (Airflow); streaming handles
ingestion and the per-user windowed features that do make sense record by record.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import BRONZE, GOLD, KAFKA_BOOTSTRAP, SILVER, TWEET_TOPIC

CHECKPOINTS = f"{BRONZE}/_checkpoints"


def read_stream(spark: SparkSession) -> DataFrame:
  # The replayed messages carry Silver tweet rows, so Silver's schema parses them.
  schema = spark.read.format("delta").load(f"{SILVER}/tweet").schema
  return (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TWEET_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .select(
      F.from_json(F.col("value").cast("string"), schema).alias("t"),
      F.col("timestamp").alias("ingested_at"),
    )
    .select("t.*", "ingested_at")
  )


def window_features(tweets: DataFrame) -> DataFrame:
  return (
    tweets
    .withColumn("event_time", F.to_timestamp("created_at"))
    .withWatermark("event_time", "1 hour")
    .groupBy(F.window("event_time", "1 hour"), F.col("author_id"))
    .agg(
      F.count("*").alias("tweets"),
      F.avg(F.col("text").startswith("RT @").cast("double")).alias("retweet_ratio"),
      F.avg(F.col("in_reply_to_user_id").isNotNull().cast("double")).alias("reply_ratio"),
      F.avg("public_metrics.like_count").alias("avg_likes"),
    )
    .select(
      F.col("window.start").alias("window_start"),
      F.col("window.end").alias("window_end"),
      "author_id", "tweets", "retweet_ratio", "reply_ratio", "avg_likes",
    )
  )


def start(spark: SparkSession, trigger: str = "1 minute") -> None:
  tweets = read_stream(spark)

  (
    tweets.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/tweet_stream")
    .trigger(processingTime=trigger)
    .queryName("tweet_stream_to_bronze")
    .start(f"{BRONZE}/tweet_stream")
  )

  (
    window_features(tweets).writeStream
    .format("delta")
    .outputMode("append")  # a window is written once the watermark passes its end
    .option("checkpointLocation", f"{CHECKPOINTS}/stream_features")
    .trigger(processingTime=trigger)
    .queryName("user_window_features")
    .start(f"{GOLD}/stream_features")
  )

  spark.streams.awaitAnyTermination()

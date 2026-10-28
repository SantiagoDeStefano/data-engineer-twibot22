from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

from config.spark_config import CRAWLED, BRONZE

TWEET_METRICS_SCHEMA = StructType([
  StructField("retweet_count", LongType(), True),
  StructField("reply_count", LongType(), True),
  StructField("like_count", LongType(), True),
  StructField("quote_count", LongType(), True),
])

TWEET_SCHEMA = StructType([
  StructField("id", StringType(), True),
  StructField("author_id", StringType(), True),
  StructField("conversation_id", LongType(), True),
  StructField("created_at", StringType(), True),
  StructField("text", StringType(), True),
  StructField("lang", StringType(), True),
  StructField("source", StringType(), True),
  StructField("in_reply_to_user_id", StringType(), True),
  StructField("possibly_sensitive", BooleanType(), True),
  StructField("public_metrics", TWEET_METRICS_SCHEMA, True),
  StructField("entities", StringType(), True),
  StructField("attachments", StringType(), True),
  StructField("context_annotations", StringType(), True),
  StructField("geo", StringType(), True),
  StructField("referenced_tweets", StringType(), True),
  StructField("reply_settings", StringType(), True),
  StructField("withheld", StringType(), True),
  StructField("user_id", StringType(), True),
])

def read_tweets(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .schema(TWEET_SCHEMA)
    .json(f"{CRAWLED}/tweet_0.json")
  )

def validate_tweets(df: DataFrame) -> None:
  invalid = df.filter(
    F.col("id").isNull()
    | (F.trim(F.col("id")) == "")
    | F.col("author_id").isNull()
    | (F.trim(F.col("author_id")) == "")
    | F.col("user_id").isNull()
    | (F.trim(F.col("user_id")) == "")
  )

  invalid_samples = invalid.limit(5).collect()

  if invalid_samples:
    raise ValueError(
      f"tweet: id, author_id, and user_id "
      f"must be present. Samples: {invalid_samples}"
    )

def write_tweets(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .save(f"{BRONZE}/tweet")
  )

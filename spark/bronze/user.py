from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

from config.spark_config import CRAWLED, BRONZE

USER_METRICS_SCHEMA = StructType([
  StructField("followers_count", LongType(), True),
  StructField("following_count", LongType(), True),
  StructField("tweet_count", LongType(), True),
  StructField("listed_count", LongType(), True),
])

USER_SCHEMA = StructType([
  StructField("created_at", StringType(), True),
  StructField("description", StringType(), True),
  StructField("entities", StringType(), True),
  StructField("id", StringType(), True),
  StructField("location", StringType(), True),
  StructField("name", StringType(), True),
  StructField("pinned_tweet_id", StringType(), True),
  StructField("profile_image_url", StringType(), True),
  StructField("protected", BooleanType(), True),
  StructField("public_metrics", USER_METRICS_SCHEMA, True),
  StructField("url", StringType(), True),
  StructField("username", StringType(), True),
  StructField("verified", BooleanType(), True),
  StructField("withheld", StringType(), True),
])


def read_users(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .schema(USER_SCHEMA)
    .json(f"{CRAWLED}/user.json")
  )


def validate_users(df: DataFrame) -> None:
  invalid = df.filter(
    F.col("id").isNull()
    | (F.trim(F.col("id")) == "")
  )

  invalid_samples = invalid.limit(5).collect()

  if invalid_samples:
    raise ValueError(
      f"user: id must not be null or empty. "
      f"Samples: {invalid_samples}"
    )


def write_users(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .save(f"{BRONZE}/user")
  )

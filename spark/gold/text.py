from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import GOLD, SILVER

MAX_TWEETS_PER_USER = 20  


def read_users(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .format("delta")
    .load(f"{SILVER}/user")
  )


def read_tweets(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .format("delta")
    .load(f"{SILVER}/tweet")
  )


def transformation_text(users: DataFrame, tweets: DataFrame) -> DataFrame:
  """id, description, newest 20 tweets: the input embed.py needs for RoBERTa."""
  latest = (
    tweets.select(
      F.col("author_id").alias("id"),
      F.struct(
        F.to_timestamp("created_at").alias("ts"), 
        F.col("text").alias("text")).alias("t"),
    )
    .groupBy("id")
    .agg(F.sort_array(F.collect_list("t"), asc=False).alias("ts_text"))
    .select("id", F.slice(F.col("ts_text.text"), 1, MAX_TWEETS_PER_USER).alias("tweets"))       # Extract the newest 20 tweet contents
  )
  
  return (
    users
    .select("id", "description")
    .join(latest, "id", "left")
    .withColumn("tweets", F.coalesce("tweets", F.array().cast("array<string>")))
  )


def write_text(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD}/user_text")
  )

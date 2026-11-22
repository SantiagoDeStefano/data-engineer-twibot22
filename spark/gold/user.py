from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import GOLD, SILVER

DEFAULT_PROFILE_IMAGE = (
  "https://abs.twimg.com/sticky/default_profile_images/default_profile_normal.png"
)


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


def tweet_stats(tweets: DataFrame) -> DataFrame:
  # Calculate behavioral statistics for each user.
  is_rt = F.col("text").startswith("RT @")
  is_reply = F.col("in_reply_to_user_id").isNotNull()

  return (
    tweets
    .groupBy(F.col("author_id").alias("id"))
    .agg(
      F.count("*").alias("crawled_tweets"),
      F.avg(is_rt.cast("double")).alias("retweet_ratio"),
      F.avg(is_reply.cast("double")).alias("reply_ratio"),
      F.avg("public_metrics.like_count").alias("avg_likes"),
      F.avg("public_metrics.retweet_count").alias("avg_retweets"),
      F.count_distinct("source").alias("distinct_sources"),
    )
  )


def transformation_users(users: DataFrame, tweets: DataFrame) -> DataFrame:
  # Calculate account age in days
  created_s = F.unix_timestamp(F.to_timestamp("created_at"))

  # Extract numerical and categorical user features
  base = users.select(
    "id",
    "username",
    "description",
    F.col("public_metrics.followers_count").alias("followers"),
    F.col("public_metrics.following_count").alias("following"),
    F.col("public_metrics.tweet_count").alias("tweets"),
    F.col("public_metrics.listed_count").alias("listed"),
    F.floor(
      (F.unix_timestamp(F.current_timestamp()) - created_s) / 86400
    ).alias("active_days"),
    F.length(
      F.coalesce(F.col("name"), F.lit(""))
    ).alias("screen_name_length"),
    F.when(F.col("protected"), 1.0).otherwise(0.0).alias("protected"),
    F.when(F.col("verified"), 1.0).otherwise(0.0).alias("verified"),
    F.when(
      F.col("profile_image_url").isNull()
      | (F.col("profile_image_url") == "")
      | (F.col("profile_image_url") == DEFAULT_PROFILE_IMAGE),
      1.0,
    ).otherwise(0.0).alias("default_profile_image"),
  )

  # Join profile features with tweet behavioral statistics
  return (
    base
    .join(tweet_stats(tweets), "id", "left")
    .fillna(
      0, 
      subset=[
        "crawled_tweets", 
        "retweet_ratio", 
        "reply_ratio", 
        "avg_likes", 
        "avg_retweets", 
        "distinct_sources",
      ],
    )
    .withColumn("event_timestamp", F.current_timestamp())  # Feast needs a timestamp column
  )


def write_users(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD}/user_features")
  )

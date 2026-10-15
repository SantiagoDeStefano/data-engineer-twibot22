# spark/bronze_to_silver.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, lit, concat

MINIO = "http://minio.minio.svc:9000"
ACCESS = "admin"
SECRET = "changeme123"
BRONZE = "s3a://bronze/crawled"
SILVER = "s3a://silver/crawled"

spark = (SparkSession.builder
    .appName("bronze_to_silver")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO)
    .config("spark.hadoop.fs.s3a.access.key", ACCESS)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())

# --- users ---
users = spark.read.json(f"{BRONZE}/user_test.json", multiLine=True)
users = (users
    .select(
        "id", "username", "name", "description", "location",
        "protected", "verified", "profile_image_url", "url",
        "pinned_tweet_id", "withheld",
        to_timestamp("created_at").alias("created_at"),
        col("public_metrics.followers_count").alias("followers_count"),
        col("public_metrics.following_count").alias("following_count"),
        col("public_metrics.tweet_count").alias("tweet_count"),
        col("public_metrics.listed_count").alias("listed_count"),
    )
    .dropDuplicates(["id"])
)
users.write.mode("overwrite").json(f"{SILVER}/user.jsonl")

# --- tweets ---
tweets = spark.read.json(f"{BRONZE}/tweet_test.json", multiLine=True)
tweets = (tweets
    .select(
        "id", "author_id", "text",
        to_timestamp("created_at").alias("created_at"),
        "conversation_id", "lang", "source",
        "in_reply_to_user_id", "possibly_sensitive",
        col("public_metrics.retweet_count").alias("retweet_count"),
        col("public_metrics.reply_count").alias("reply_count"),
        col("public_metrics.like_count").alias("like_count"),
        col("public_metrics.quote_count").alias("quote_count"),
        "attachments", "context_annotations", "geo",
        "referenced_tweets", "reply_settings", "withheld",
    )
    .drop("user_id")  # TwiBot-22 doesn't have this
    .dropDuplicates(["id"])
)
tweets.write.mode("overwrite").json(f"{SILVER}/tweet.jsonl")

# --- edges ---
edges = spark.read.csv(f"{BRONZE}/edge_test.csv", header=True, sep="\t")

# Original: all "following"
following = edges.filter(col("relation") == "following")

# Flip to get "followers": B followers A means A following B
followers = (following
    .select(
        col("target_id").alias("source_id"),
        lit("followers").alias("relation"),
        col("source_id").alias("target_id"),
    )
)

# Union both
all_edges = following.unionByName(followers)
all_edges.write.mode("overwrite").option("header", True).csv(f"{SILVER}/edge.csv")

print("Done. Bronze → Silver complete.")
spark.stop()
# spark/bronze_to_silver.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, struct, array, to_timestamp,
    regexp_replace, substring
)
from pyspark.sql.types import (
    IntegerType, LongType, StringType,
    ArrayType, StructType, StructField, BooleanType
)

MINIO = "http://minio.bigdata.svc:9000"
ACCESS = "admin"
SECRET = "admin123"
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

# --- URL struct schema for entities ---
url_struct = ArrayType(StructType([
    StructField("start", IntegerType()),
    StructField("end", IntegerType()),
    StructField("url", StringType()),
    StructField("expanded_url", StringType()),
    StructField("display_url", StringType()),
]))

# --- users ---
users = spark.read.json(f"{BRONZE}/user_test.json", multiLine=True)
users = (users
    .select(
        col("created_at"),
        col("description"),
        struct(
            struct(
                lit(None).cast(url_struct).alias("urls")
            ).alias("url"),
            struct(
                lit(None).cast(url_struct).alias("urls")
            ).alias("description"),
        ).alias("entities"),
        col("id"),
        col("location"),
        col("name"),
        lit(None).cast("string").alias("pinned_tweet_id"),
        col("profile_image_url"),
        col("protected"),
        struct(
            col("followers_count").cast("int").alias("followers_count"),
            col("following_count").cast("int").alias("following_count"),
            col("tweet_count").cast("int").alias("tweet_count"),
            lit(None).cast("int").alias("listed_count"),
        ).alias("public_metrics"),
        lit(None).cast("string").alias("url"),
        col("username"),
        col("verified"),
        lit(None).cast("string").alias("withheld"),
    )
    .dropDuplicates(["id"])
)
users.write.mode("overwrite").json(f"{SILVER}/user.jsonl")

# --- mention struct schema ---
mention_struct = ArrayType(StructType([
    StructField("screen_name", StringType()),
    StructField("name", StringType()),
    StructField("id", LongType()),
    StructField("id_str", StringType()),
    StructField("indices", ArrayType(IntegerType())),
]))

media_struct = ArrayType(StructType([
    StructField("id", LongType()),
    StructField("id_str", StringType()),
    StructField("indices", ArrayType(IntegerType())),
    StructField("media_url", StringType()),
    StructField("media_url_https", StringType()),
    StructField("url", StringType()),
    StructField("display_url", StringType()),
    StructField("expanded_url", StringType()),
    StructField("type", StringType()),
]))

# --- tweets ---
tweets = spark.read.json(f"{BRONZE}/tweet_test.json", multiLine=True)
tweets = (tweets
    .select(
        lit(None).cast("string").alias("attachments"),
        # Strip 'u' prefix from author_id, cast to long to match TwiBot-22
        regexp_replace(col("author_id"), "^u", "").cast("long").alias("author_id"),
        lit(None).cast("string").alias("context_annotations"),
        col("conversation_id").cast("long"),
        col("created_at"),
        struct(
            lit(None).cast(ArrayType(StringType())).alias("hashtags"),
            lit(None).cast(ArrayType(StringType())).alias("symbols"),
            lit(None).cast(mention_struct).alias("user_mentions"),
            lit(None).cast(ArrayType(StringType())).alias("urls"),
            lit(None).cast(media_struct).alias("media"),
        ).alias("entities"),
        lit(None).cast("string").alias("geo"),
        col("id"),
        col("in_reply_to_user_id").cast("long"),
        col("lang"),
        col("possibly_sensitive"),
        struct(
            col("retweet_count").cast("int").alias("retweet_count"),
            col("reply_count").cast("int").alias("reply_count"),
            col("like_count").cast("int").alias("like_count"),
            col("quote_count").cast("int").alias("quote_count"),
        ).alias("public_metrics"),
        lit(None).cast("string").alias("referenced_tweets"),
        lit(None).cast("string").alias("reply_settings"),
        lit(None).cast("string").alias("source"),
        col("text"),
        lit(None).cast("string").alias("withheld"),
    )
    .dropDuplicates(["id"])
)
tweets.write.mode("overwrite").json(f"{SILVER}/tweet.jsonl")

# --- edges ---
edges = spark.read.csv(f"{BRONZE}/edge_test.csv", header=True)
following = edges.filter(col("relation") == "following")
followers = (following
    .select(
        col("target_id").alias("source_id"),
        lit("followers").alias("relation"),
        col("source_id").alias("target_id"),
    )
)
all_edges = following.unionByName(followers)
all_edges.write.mode("overwrite").option("header", True).csv(f"{SILVER}/edge.csv")

print("Done. Bronze → Silver complete.")
spark.stop()
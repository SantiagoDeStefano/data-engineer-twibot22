from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, regexp_replace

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

# --- users: passthrough + dedup ---
users = spark.read.json(f"{BRONZE}/user_test.json", multiLine=True)
users = users.dropDuplicates(["id"])
users.write.mode("overwrite").option("ignoreNullFields", "false").json(f"{SILVER}/user.jsonl")

# --- tweets: drop user_id + dedup ---
tweets = spark.read.json(f"{BRONZE}/tweet_test.json", multiLine=True)
tweets = tweets.drop("user_id").dropDuplicates(["id"])
tweets.write.mode("overwrite").option("ignoreNullFields", "false").json(f"{SILVER}/tweet.jsonl")

# --- edges: flip following → followers ---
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
import os
from pyspark.sql import SparkSession

CRAWLED = "s3a://crawled"
BRONZE = "s3a://bronze-delta"
SILVER = "s3a://silver-delta"
GOLD = "s3a://gold-delta"

def create_spark(app_name: str = "twibot22") -> SparkSession:
  return (
    SparkSession.builder
    .appName(app_name)

    # Delta Lake configuration
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    # MinIO S3A configuration
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
  )

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka.bigdata.svc:9092")
TWEET_TOPIC = "tweets"

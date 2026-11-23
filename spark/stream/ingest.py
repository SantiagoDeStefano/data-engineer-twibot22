"""Consumer: Spark Structured Streaming, Kafka -> Bronze, run once (trigger availableNow).

Reads everything the replay sent for the current run in micro-batches, appends it to
bronze-delta/{user,tweet,edge} with the exact Bronze schemas, then stops. The usual
Silver -> Gold -> to_pt pipelines run on it unchanged.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from bronze.edge import EDGE_SCHEMA
from bronze.tweet import TWEET_SCHEMA
from bronze.user import USER_SCHEMA
from config.spark_config import BRONZE, KAFKA_BOOTSTRAP
from stream.replay import RUN_ID_PATH, topic

TABLES = {  # topic name -> (Bronze table, schema)
  "users": ("user", USER_SCHEMA),
  "tweets": ("tweet", TWEET_SCHEMA),
  "edges": ("edge", EDGE_SCHEMA),
}


def current_run_id(spark: SparkSession) -> str:
  return spark.read.text(RUN_ID_PATH).first()[0].strip()


def reset_bronze(spark: SparkSession, run_id: str) -> None:
  """Demo runs start from an empty Bronze, so a rerun does not duplicate rows."""
  jvm = spark.sparkContext._jvm
  conf = spark.sparkContext._jsc.hadoopConfiguration()
  for table, _ in TABLES.values():
    path = jvm.org.apache.hadoop.fs.Path(f"{BRONZE}/{table}")
    path.getFileSystem(conf).delete(path, True)
  ckpt = jvm.org.apache.hadoop.fs.Path(f"{BRONZE}/_stream/checkpoints/{run_id}")
  ckpt.getFileSystem(conf).delete(ckpt, True)


def read_topic(spark: SparkSession, name: str, schema: StructType) -> DataFrame:
  return (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", name)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 2000)  # small micro-batches, visible in the logs/UI
    .load()
    .select(
      F.col("key").cast("string").alias("msg_id"),
      F.from_json(F.col("value").cast("string"), schema).alias("r"),
    )
    .dropDuplicates(["msg_id"])  # undo the Kafka sink's at-least-once re-sends
    .select("r.*")
  )


def ingest(spark: SparkSession) -> dict[str, int]:
  run_id = current_run_id(spark)
  reset_bronze(spark, run_id)
  # dropDuplicates keeps streaming state, stored per shuffle partition and saved to MinIO every
  # micro-batch; the default 200 partitions makes each batch write 200 state files per query.
  spark.conf.set("spark.sql.shuffle.partitions", "4")

  queries = []
  for name, (table, schema) in TABLES.items():
    queries.append(
      read_topic(spark, topic(name, run_id), schema)
      .writeStream.format("delta")
      .outputMode("append")
      .option("checkpointLocation", f"{BRONZE}/_stream/checkpoints/{run_id}/{table}")
      .trigger(availableNow=True)
      .queryName(f"bronze_{table}")
      .start(f"{BRONZE}/{table}")
    )
  for q in queries:
    q.awaitTermination()

  return {table: spark.read.format("delta").load(f"{BRONZE}/{table}").count()
          for table, _ in TABLES.values()}

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import GOLD, SILVER


def read_edges(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .format("delta")
    .load(f"{SILVER}/edge")
  )


def read_users(spark: SparkSession) -> DataFrame:
  return (
    spark.read
    .format("delta")
    .load(f"{SILVER}/user")
  )


def transformation_edges(edges: DataFrame, users: DataFrame) -> DataFrame:
  """Keep edges whose both ends are crawled users; etype 0=followers, 1=following (as to_pt.py)."""
  ids = users.select("id")
  
  return (
    edges
    .join(ids.withColumnRenamed("id", "source_id"), "source_id", "left_semi")
    .join(ids.withColumnRenamed("id", "target_id"), "target_id", "left_semi")
    .dropDuplicates(["source_id", "target_id", "relation"])
    .select(
      "source_id",
      "target_id",
      "relation",
      F.when(
        F.col("relation") == "followers", 0).otherwise(1).alias("etype"),
    )
  )


def write_edges(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD}/edge")
  )

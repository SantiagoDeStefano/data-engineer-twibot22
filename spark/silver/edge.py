from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import BRONZE, SILVER


def read_edges(spark: SparkSession) -> DataFrame:
  return (
    spark.read
      .format("delta")
      .load(f"{BRONZE}/edge")
  )


def transformation_edges(df: DataFrame) -> DataFrame:
  following = df.filter(
    F.col("relation") == "following"
  ).select(
    "source_id",
    "relation",
    "target_id"
  )

  followers = following.select(
    F.col("target_id").alias("source_id"),
    F.lit("followers").alias("relation"),
    F.col("source_id").alias("target_id")
  )

  return following.unionByName(followers)


def write_edges(df: DataFrame) -> None:
  return (
    df.write
      .format("delta")
      .mode("overwrite")
      .save(f"{SILVER}/edge")
  )

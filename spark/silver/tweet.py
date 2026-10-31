from pyspark.sql import DataFrame, SparkSession

from config.spark_config import BRONZE, SILVER


def read_tweets(spark: SparkSession) -> DataFrame:
  return (
    spark.read
      .format("delta")
      .load(f"{BRONZE}/tweet")
  )


def transformation_tweets(df: DataFrame) -> DataFrame:
  return(
    df.drop("user_id")
    .dropDuplicates(["id"])
  )


def write_tweets(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .save(f"{SILVER}/tweet")
  )

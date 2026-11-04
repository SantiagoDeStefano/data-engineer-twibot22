from pyspark.sql import DataFrame, SparkSession

from config.spark_config import BRONZE, SILVER


def read_users(spark: SparkSession) -> DataFrame:
  return (
    spark.read
      .format("delta")
      .load(f"{BRONZE}/user")
  )


def transformation_users(df: DataFrame) ->DataFrame:
  return df.dropDuplicates(["id"])        


def write_users(df: DataFrame) -> None:
  (
    df.write
    .format("delta")
    .mode("overwrite")
    .save(f"{SILVER}/user")
  )

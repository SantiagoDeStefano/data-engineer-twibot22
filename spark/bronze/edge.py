from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F

from config.spark_config import CRAWLED, BRONZE

EDGE_SCHEMA = StructType([
  StructField("source_id", StringType(), True),
  StructField("relation", StringType(), True),
  StructField("target_id", StringType(), True),
])

def read_edges(spark: SparkSession) -> DataFrame:
  return (
    spark.read
      .option("header", "true")
      .option("enforceSchema", "false")
      .schema(EDGE_SCHEMA)
      .csv(f"{CRAWLED}/edge.csv")
  )

def validate_edges(df: DataFrame) -> None:
  invalid = df.filter(
    F.col("source_id").isNull()
    | (F.trim(F.col("source_id")) == "")
    | F.col("target_id").isNull()
    | (F.trim(F.col("target_id")) == "")
    | F.col("relation").isNull()
    | (F.trim(F.col("relation")) == "")
  )

  invalid_samples = invalid.limit(5).collect()

  if invalid_samples:
    raise ValueError(
      f"edge: source_id, target_id, and relation "
      f"must be present. Samples: {invalid_samples}"
    )

def write_edges(df: DataFrame) -> None:
  return (
    df.write
      .format("delta")
      .mode("overwrite")
      .save(f"{BRONZE}/edge")
  )

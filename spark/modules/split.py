from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

SPLIT_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("split", StringType(), True),
])


def read_splits(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(SPLIT_SCHEMA)
        .csv(path)
    )


def validate_splits(df: DataFrame) -> None:
    invalid = df.where(
        F.col("id").isNull()
        | (F.trim(F.col("id")) == "")
        | F.col("split").isNull()
        | (~F.col("split").isin("train", "valid", "test"))
    )
    if invalid.limit(1).count() > 0:
        invalid.show(5, truncate=False)
        raise ValueError("split: null/empty IDs or invalid split values")


def write_splits(df: DataFrame, delta_path: str) -> None:
    if not delta_path:
        print("SPLIT_DELTA_PATH is empty: skipping.")
        return
    df.write.format("delta").mode("overwrite").save(delta_path)
    print(f"Wrote splits Delta: {delta_path}")
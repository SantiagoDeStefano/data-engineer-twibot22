from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

LABEL_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("label", StringType(), True),
])


def read_labels(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(LABEL_SCHEMA)
        .csv(path)
    )


def validate_labels(df: DataFrame) -> None:
    invalid = df.where(
        F.col("id").isNull()
        | (F.trim(F.col("id")) == "")
        | F.col("label").isNull()
        | (~F.col("label").isin("human", "bot"))
    )
    if invalid.limit(1).count() > 0:
        invalid.show(5, truncate=False)
        raise ValueError("label: null/empty IDs or invalid labels")


def write_labels(df: DataFrame, delta_path: str) -> None:
    if not delta_path:
        print("LABEL_DELTA_PATH is empty: skipping.")
        return
    df.write.format("delta").mode("overwrite").save(delta_path)
    print(f"Wrote labels Delta: {delta_path}")
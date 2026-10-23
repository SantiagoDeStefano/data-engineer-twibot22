from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

EDGE_SCHEMA = StructType([
    StructField("source_id", StringType(), True),
    StructField("relation", StringType(), True),
    StructField("target_id", StringType(), True),
])


def read_edges(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(EDGE_SCHEMA)
        .csv(path)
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
    if invalid.limit(1).count() > 0:
        invalid.show(5, truncate=False)
        raise ValueError("edge: source_id, target_id, and relation must be present")


def write_edges(df: DataFrame, delta_path: str) -> None:
    if not delta_path:
        print("EDGE_DELTA_PATH is empty: skipping.")
        return
    df.write.format("delta").mode("overwrite").save(delta_path)
    print(f"Wrote edges Delta: {delta_path}")
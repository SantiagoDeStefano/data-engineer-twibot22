from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

USER_METRICS_SCHEMA = StructType([
    StructField("followers_count", LongType(), True),
    StructField("following_count", LongType(), True),
    StructField("tweet_count", LongType(), True),
    StructField("listed_count", LongType(), True),
])

USER_SCHEMA = StructType([
    StructField("created_at", StringType(), True),
    StructField("description", StringType(), True),
    StructField("entities", StringType(), True),
    StructField("id", StringType(), True),
    StructField("location", StringType(), True),
    StructField("name", StringType(), True),
    StructField("pinned_tweet_id", StringType(), True),
    StructField("profile_image_url", StringType(), True),
    StructField("protected", BooleanType(), True),
    StructField("public_metrics", USER_METRICS_SCHEMA, True),
    StructField("url", StringType(), True),
    StructField("username", StringType(), True),
    StructField("verified", BooleanType(), True),
    StructField("withheld", StringType(), True),
])


def _preserve_nested_as_json(df: DataFrame, column_name: str):
    """Serialize flexible nested content as JSON string."""
    if column_name not in df.columns:
        return F.lit(None).cast("string").alias(column_name)
    column_type = df.schema[column_name].dataType
    if isinstance(column_type, (StructType, ArrayType, MapType)):
        return F.to_json(F.col(column_name), {"ignoreNullFields": "false"}).alias(column_name)
    return F.col(column_name).cast("string").alias(column_name)


def read_users(spark: SparkSession, path: str) -> DataFrame:
    raw = (
        spark.read
        .option("samplingRatio", 1.0)
        .option("dropFieldIfAllNull", "false")
        .json(path)
    )

    # Handle missing columns (crawled vs twibot22 may differ slightly)
    for field in USER_SCHEMA.fields:
        if field.name not in raw.columns:
            raw = raw.withColumn(field.name, F.lit(None).cast(field.dataType))

    # Normalize public_metrics
    source_metrics_type = raw.schema["public_metrics"].dataType
    if isinstance(source_metrics_type, (StructType, MapType)):
        metrics = F.from_json(
            F.to_json(F.col("public_metrics"), {"ignoreNullFields": "false"}),
            USER_METRICS_SCHEMA,
        ).alias("public_metrics")
    else:
        metrics = F.from_json(
            F.col("public_metrics").cast("string"),
            USER_METRICS_SCHEMA,
        ).alias("public_metrics")

    return raw.select(
        F.col("created_at").cast("string"),
        F.col("description").cast("string"),
        _preserve_nested_as_json(raw, "entities"),
        F.col("id").cast("string"),
        F.col("location").cast("string"),
        F.col("name").cast("string"),
        F.col("pinned_tweet_id").cast("string"),
        F.col("profile_image_url").cast("string"),
        F.col("protected").cast("boolean"),
        metrics,
        F.col("url").cast("string"),
        F.col("username").cast("string"),
        F.col("verified").cast("boolean"),
        _preserve_nested_as_json(raw, "withheld"),
    )


def validate_users(df: DataFrame) -> None:
    missing_id = df.where(
        F.col("id").isNull() | (F.trim(F.col("id")) == "")
    )
    if missing_id.limit(1).count() > 0:
        missing_id.show(5, truncate=False)
        raise ValueError("user: id must not be null/blank")


def write_users(df: DataFrame, delta_path: str) -> None:
    if not delta_path:
        print("USER_DELTA_PATH is empty: skipping.")
        return
    df.write.format("delta").mode("overwrite").save(delta_path)
    print(f"Wrote users Delta: {delta_path}")
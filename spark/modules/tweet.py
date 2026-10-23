from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

TWEET_METRICS_SCHEMA = StructType([
    StructField("retweet_count", LongType(), True),
    StructField("reply_count", LongType(), True),
    StructField("like_count", LongType(), True),
    StructField("quote_count", LongType(), True),
])

TWEET_SCHEMA = StructType([
    StructField("attachments", StringType(), True),
    StructField("author_id", StringType(), True),
    StructField("context_annotations", StringType(), True),
    StructField("conversation_id", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("entities", StringType(), True),
    StructField("geo", StringType(), True),
    StructField("id", StringType(), True),
    StructField("in_reply_to_user_id", StringType(), True),
    StructField("lang", StringType(), True),
    StructField("possibly_sensitive", BooleanType(), True),
    StructField("public_metrics", TWEET_METRICS_SCHEMA, True),
    StructField("referenced_tweets", StringType(), True),
    StructField("reply_settings", StringType(), True),
    StructField("source", StringType(), True),
    StructField("text", StringType(), True),
    StructField("withheld", StringType(), True),
])

NESTED_JSON_COLUMNS = {
    "attachments", "context_annotations", "entities", "geo",
    "referenced_tweets", "withheld",
}


def _field(df: DataFrame, name: str):
    if name not in df.columns:
        return F.lit(None)
    return F.col(name)


def _json_value(df: DataFrame, name: str):
    if name not in df.columns:
        return F.lit(None).cast("string").alias(name)
    data_type = df.schema[name].dataType
    if isinstance(data_type, (ArrayType, MapType, StructType)):
        return F.to_json(F.col(name), {"ignoreNullFields": "false"}).alias(name)
    return F.col(name).cast("string").alias(name)


def read_tweets(
    spark: SparkSession,
    path: str,
    *,
    multiline: bool = False,
) -> DataFrame:
    raw = (
        spark.read
        .option("multiLine", str(multiline).lower())
        .option("samplingRatio", 1.0)
        .option("dropFieldIfAllNull", "false")
        .json(path)
    )

    # Drop user_id if present (crawled data has it, twibot22 doesn't)
    if "user_id" in raw.columns:
        raw = raw.drop("user_id")

    # Add missing columns as null
    for field in TWEET_SCHEMA.fields:
        if field.name not in raw.columns and field.name != "public_metrics":
            raw = raw.withColumn(field.name, F.lit(None).cast(field.dataType))

    # Normalize public_metrics
    source_metrics_type = (
        raw.schema["public_metrics"].dataType
        if "public_metrics" in raw.columns else None
    )
    if isinstance(source_metrics_type, (StructType, MapType)):
        normalized_metrics = F.from_json(
            F.to_json(F.col("public_metrics"), {"ignoreNullFields": "false"}),
            TWEET_METRICS_SCHEMA,
        ).alias("public_metrics")
    else:
        normalized_metrics = F.from_json(
            _field(raw, "public_metrics").cast("string"),
            TWEET_METRICS_SCHEMA,
        ).alias("public_metrics")

    expressions = []
    for field in TWEET_SCHEMA.fields:
        name = field.name
        if name == "public_metrics":
            expressions.append(normalized_metrics)
        elif name in NESTED_JSON_COLUMNS:
            expressions.append(_json_value(raw, name))
        else:
            expressions.append(_field(raw, name).cast(field.dataType).alias(name))

    return raw.select(*expressions)


def validate_tweets(df: DataFrame) -> None:
    missing_ids = df.where(
        F.col("id").isNull() | (F.trim(F.col("id")) == "")
    )
    if missing_ids.limit(1).count() > 0:
        missing_ids.show(5, truncate=False)
        raise ValueError("tweet: id must not be null or blank")


def write_tweets(
    df: DataFrame,
    delta_path: str,
    *,
    mode: str = "overwrite",
) -> None:
    if not delta_path:
        print("TWEET_DELTA_PATH is empty: skipping.")
        return
    df.write.format("delta").mode(mode).save(delta_path)
    print(f"Wrote tweets Delta ({mode}): {delta_path}")
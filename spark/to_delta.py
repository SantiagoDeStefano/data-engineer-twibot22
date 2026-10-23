from __future__ import annotations

import argparse
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import DataFrame, SparkSession

from modules.user import USER_SCHEMA, read_users, validate_users, write_users
from modules.tweet import (
    TWEET_SCHEMA, read_tweets, stream_json_array_to_jsonl,
    validate_tweets, write_tweets,
)
from modules.edge import EDGE_SCHEMA, read_edges, validate_edges, write_edges
from modules.label import LABEL_SCHEMA, read_labels, validate_labels, write_labels
from modules.split import SPLIT_SCHEMA, read_splits, validate_splits, write_splits

# --- MinIO config ---
MINIO_ENDPOINT = "http://minio.bigdata.svc:9000"
MINIO_ACCESS = "admin"
MINIO_SECRET = "admin123"

# --- Silver paths (input) ---
TWIBOT_SILVER = "s3a://silver/twibot22"
CRAWLED_SILVER = "s3a://silver/crawled"

# --- Gold paths (output) ---
GOLD = "s3a://gold"
USER_DELTA_PATH = f"{GOLD}/users"
TWEET_DELTA_PATH = f"{GOLD}/tweets"
EDGE_DELTA_PATH = f"{GOLD}/edges"
LABEL_DELTA_PATH = f"{GOLD}/labels"
SPLIT_DELTA_PATH = f"{GOLD}/splits"

# TwiBot-22 has 9 tweet shards
TWIBOT_TWEET_PATHS = [f"{TWIBOT_SILVER}/tweet_{i}.jsonl" for i in range(9)]
CRAWLED_TWEET_PATH = f"{CRAWLED_SILVER}/tweet.jsonl"


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("silver-to-gold-delta")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return builder.getOrCreate()


def run_users(spark: SparkSession) -> None:
    """Read users from both sources, validate, union, write Gold Delta."""
    print("Processing users ...")

    twibot = read_users(spark, f"{TWIBOT_SILVER}/user.jsonl")
    validate_users(twibot)
    print(f"  twibot22 users: {twibot.count()}")

    crawled = read_users(spark, f"{CRAWLED_SILVER}/user.jsonl")
    validate_users(crawled)
    print(f"  crawled users: {crawled.count()}")

    combined = twibot.unionByName(crawled, allowMissingColumns=True)
    combined = combined.dropDuplicates(["id"])
    print(f"  combined users: {combined.count()}")

    write_users(combined, USER_DELTA_PATH)


def run_tweets(spark: SparkSession) -> None:
    """Read tweets from both sources shard-by-shard, validate, write Gold Delta."""
    print("Processing tweets ...")

    # TwiBot-22: 9 shards, first overwrites then append
    for i, path in enumerate(TWIBOT_TWEET_PATHS):
        print(f"  twibot22 shard {i + 1}/9: {path}")
        df = read_tweets(spark, path, multiline=False)
        validate_tweets(df)
        write_tweets(df, TWEET_DELTA_PATH,
                     mode="overwrite" if i == 0 else "append")

    # Crawled tweets: append
    print(f"  crawled tweets: {CRAWLED_TWEET_PATH}")
    crawled = read_tweets(spark, CRAWLED_TWEET_PATH, multiline=False)
    validate_tweets(crawled)
    write_tweets(crawled, TWEET_DELTA_PATH, mode="append")


def run_edges(spark: SparkSession) -> None:
    """Read edges from both sources, validate, union, write Gold Delta."""
    print("Processing edges ...")

    twibot = read_edges(spark, f"{TWIBOT_SILVER}/edge.csv")
    validate_edges(twibot)
    print(f"  twibot22 edges: {twibot.count()}")

    crawled = read_edges(spark, f"{CRAWLED_SILVER}/edge.csv")
    validate_edges(crawled)
    print(f"  crawled edges: {crawled.count()}")

    combined = twibot.unionByName(crawled)
    combined = combined.dropDuplicates(["source_id", "target_id", "relation"])
    print(f"  combined edges: {combined.count()}")

    write_edges(combined, EDGE_DELTA_PATH)


def run_labels(spark: SparkSession) -> None:
    """Read labels (TwiBot-22 only — crawled has no labels)."""
    print("Processing labels ...")
    df = read_labels(spark, f"{TWIBOT_SILVER}/label.csv")
    validate_labels(df)
    print(f"  labels: {df.count()}")
    write_labels(df, LABEL_DELTA_PATH)


def run_splits(spark: SparkSession) -> None:
    """Read splits (TwiBot-22 only)."""
    print("Processing splits ...")
    df = read_splits(spark, f"{TWIBOT_SILVER}/split.csv")
    validate_splits(df)
    print(f"  splits: {df.count()}")
    write_splits(df, SPLIT_DELTA_PATH)


RUNNERS = {
    "user": run_users,
    "tweet": run_tweets,
    "edge": run_edges,
    "label": run_labels,
    "split": run_splits,
}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Convert Silver → Gold Delta tables"
    )
    parser.add_argument(
        "--only",
        choices=["all"] + list(RUNNERS.keys()),
        default="all",
        help="Run only one module (default: all)",
    )
    args = parser.parse_args()

    spark = create_spark()
    try:
        if args.only == "all":
            for name, runner in RUNNERS.items():
                runner(spark)
        else:
            RUNNERS[args.only](spark)
    finally:
        spark.stop()

    print("Done. Silver → Gold Delta complete.")


if __name__ == "__main__":
    main()
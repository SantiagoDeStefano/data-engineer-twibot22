from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from modules.user import read_users, validate_users, write_users
from modules.tweet import read_tweets, validate_tweets, write_tweets
from modules.edge import read_edges, validate_edges, write_edges
from modules.label import read_labels, validate_labels, write_labels
from modules.split import read_splits, validate_splits, write_splits

# --- MinIO config ---
MINIO_ENDPOINT = "http://minio.bigdata.svc:9000"
MINIO_ACCESS = "admin"
MINIO_SECRET = "admin123"

# --- Silver paths (input, TwiBot-22 only) ---
TWIBOT_SILVER = "s3a://silver/twibot22"

# --- Gold paths (output) ---
GOLD = "s3a://gold"
USER_DELTA_PATH = f"{GOLD}/users"
TWEET_DELTA_PATH = f"{GOLD}/tweets"
EDGE_DELTA_PATH = f"{GOLD}/edges"
LABEL_DELTA_PATH = f"{GOLD}/labels"
SPLIT_DELTA_PATH = f"{GOLD}/splits"

# TwiBot-22 has 9 tweet shards
TWIBOT_TWEET_PATHS = [f"{TWIBOT_SILVER}/tweet_{i}.jsonl" for i in range(9)]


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
    """Read TwiBot-22 users, validate, write Gold Delta."""
    print("Processing users ...")

    df = read_users(spark, f"{TWIBOT_SILVER}/user.jsonl")
    validate_users(df)
    print(f"  twibot22 users: {df.count()}")

    write_users(df, USER_DELTA_PATH)


def run_tweets(spark: SparkSession) -> None:
    """Read TwiBot-22 tweets shard-by-shard, validate, write Gold Delta."""
    print("Processing tweets ...")

    for i, path in enumerate(TWIBOT_TWEET_PATHS):
        print(f"  twibot22 shard {i + 1}/9: {path}")
        df = read_tweets(spark, path, multiline=False)
        validate_tweets(df)
        write_tweets(df, TWEET_DELTA_PATH,
                     mode="overwrite" if i == 0 else "append")


def run_edges(spark: SparkSession) -> None:
    """Read TwiBot-22 edges, validate, write Gold Delta."""
    print("Processing edges ...")

    df = read_edges(spark, f"{TWIBOT_SILVER}/edge.csv")
    validate_edges(df)
    print(f"  twibot22 edges: {df.count()}")

    write_edges(df, EDGE_DELTA_PATH)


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
"""Gold Delta -> BotRGCN input tensors, replicating preprocess_1.py exactly."""
from __future__ import annotations

import os
import tempfile
from datetime import datetime, timezone
from functools import reduce

import numpy as np
import torch
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from modules.session import create_spark

GOLD = "s3a://gold"
SILVER = "s3a://silver/twibot22"
PT_PATH = f"{GOLD}/pt"
USER_INDEX_PATH = f"{GOLD}/user_index"
USER_TEXT_PATH = f"{GOLD}/user_text"

TWEET_SHARDS = 9
REFERENCE_TS = int(datetime(2020, 9, 5, tzinfo=timezone.utc).timestamp())
DEFAULT_PROFILE_IMAGE = (
    "https://abs.twimg.com/sticky/default_profile_images/default_profile_normal.png"
)


def load(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.format("delta").load(f"{GOLD}/{name}")


def read_lines(spark: SparkSession, path: str) -> DataFrame:
    # Spark splits a single file into byte ranges kept in offset order, so this id follows line order.
    return spark.read.text(path).withColumn("ord", F.monotonically_increasing_id())


def normalize_column(a):
    arr = np.asarray(a, dtype=np.float32)
    mean = arr.mean() if arr.size else 0.0
    std = arr.std() if arr.size else 0.0
    if std > 0:
        arr = (arr - mean) / std
    else:
        arr = np.zeros_like(arr, dtype=np.float32)
    np.nan_to_num(arr, copy=False)
    return arr.reshape(-1, 1)


def build_user_index(spark: SparkSession) -> DataFrame:
    order = (
        read_lines(spark, f"{SILVER}/user.jsonl")
        .select(F.get_json_object("value", "$.id").alias("id"), "ord")
        .withColumn("idx", F.row_number().over(Window.orderBy("ord")) - 1)
        .select("id", "idx")
    )
    gold_users = load(spark, "users")
    users = gold_users.join(order, "id").cache()

    expected, matched = gold_users.count(), users.count()
    if expected != matched:
        raise ValueError(f"user index: {matched} of {expected} Gold users matched user.jsonl")
    return users


def save_tensors(spark: SparkSession, tensors: dict[str, torch.Tensor]) -> None:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    fs = Path(PT_PATH).getFileSystem(conf)

    with tempfile.TemporaryDirectory() as tmp:
        for name, tensor in tensors.items():
            local = os.path.join(tmp, name)
            torch.save(tensor, local)
            # copyFromLocalFile is broken for single files on S3A in hadoop-aws 3.3.4
            out = fs.create(Path(f"{PT_PATH}/{name}"), True)
            try:
                with open(local, "rb") as f:
                    while chunk := f.read(8 << 20):
                        out.write(bytearray(chunk))
            finally:
                out.close()
            print(f"  wrote {PT_PATH}/{name} {tuple(tensor.shape)}")


def labels_and_splits(spark: SparkSession, users: DataFrame) -> dict[str, torch.Tensor]:
    print("Labels and splits ...")
    pdf = (
        users.select("id", "idx")
        .join(load(spark, "labels"), "id", "left")
        .join(load(spark, "splits"), "id", "left")
        .select(
            "idx",
            F.when(F.coalesce(F.col("label"), F.lit("human")) != "human", 1)
            .otherwise(0).alias("label"),
            "split",
        )
        .toPandas()
        .sort_values("idx")
    )
    idx = pdf["idx"].to_numpy(np.int64)
    is_train = (pdf["split"] == "train").to_numpy()
    is_test = (pdf["split"] == "test").to_numpy()
    return {
        "label.pt": torch.from_numpy(pdf["label"].to_numpy(np.int64)),
        "train_idx.pt": torch.LongTensor(idx[is_train]),
        "val_idx.pt": torch.LongTensor(idx[~is_train & ~is_test]),
        "test_idx.pt": torch.LongTensor(idx[is_test]),
    }


def edges(spark: SparkSession, users: DataFrame) -> dict[str, torch.Tensor]:
    print("Edges ...")
    ids = users.select("id", "idx")
    parts = F.split("value", ",")
    pdf = (
        read_lines(spark, f"{SILVER}/edge.csv")
        .select(
            parts[0].alias("source_id"), parts[1].alias("relation"),
            parts[2].alias("target_id"), "ord",
        )
        .where(F.col("relation").isin("followers", "following"))
        .join(ids.withColumnRenamed("id", "source_id").withColumnRenamed("idx", "src"), "source_id")
        .join(ids.withColumnRenamed("id", "target_id").withColumnRenamed("idx", "tgt"), "target_id")
        .orderBy("ord")
        .select(
            "src", "tgt",
            F.when(F.col("relation") == "followers", 0).otherwise(1).alias("etype"),
        )
        .toPandas()
    )
    if pdf.empty:
        raise ValueError("edges: no followers/following edge matched a user")
    edge_index = np.vstack((pdf["src"].to_numpy(np.int64), pdf["tgt"].to_numpy(np.int64)))
    return {
        "edge_index.pt": torch.tensor(edge_index, dtype=torch.long),
        "edge_type.pt": torch.tensor(pdf["etype"].to_numpy(np.int64), dtype=torch.long),
    }


def properties(users: DataFrame) -> dict[str, torch.Tensor]:
    print("Num/cat properties ...")
    created_s = F.unix_timestamp(F.col("created_at").cast("timestamp"))
    pdf = (
        users.select(
            "idx",
            F.col("public_metrics.followers_count").alias("followers"),
            F.floor((F.lit(REFERENCE_TS) - created_s) / 86400).alias("active_days"),
            F.length(F.coalesce(F.col("name"), F.lit(""))).alias("screen_name_length"),
            F.col("public_metrics.following_count").alias("following"),
            F.col("public_metrics.tweet_count").alias("tweets"),
            F.when(F.col("protected"), 1.0).otherwise(0.0).alias("protected"),
            F.when(F.col("verified"), 1.0).otherwise(0.0).alias("verified"),
            F.when(
                F.col("profile_image_url").isNull()
                | (F.col("profile_image_url") == "")
                | (F.col("profile_image_url") == DEFAULT_PROFILE_IMAGE),
                1.0,
            ).otherwise(0.0).alias("default_profile_image"),
        )
        .toPandas()
        .sort_values("idx")
    )

    num = np.concatenate(
        [normalize_column(pdf[c].to_numpy(np.float64))
         for c in ["followers", "active_days", "screen_name_length", "following", "tweets"]],
        axis=1,
    )
    cat = np.vstack([
        pdf["protected"].to_numpy(np.float32),
        pdf["verified"].to_numpy(np.float32),
        pdf["default_profile_image"].to_numpy(np.float32),
    ]).T
    return {
        "num_properties_tensor.pt": torch.from_numpy(num),
        "cat_properties_tensor.pt": torch.from_numpy(np.ascontiguousarray(cat)),
    }


def user_text(spark: SparkSession, users: DataFrame) -> None:
    print("User text (description + all tweets in file order) ...")
    shards = [
        read_lines(spark, f"{SILVER}/tweet_{i}.jsonl").withColumn("shard", F.lit(i))
        for i in range(TWEET_SHARDS)
    ]
    tweets = reduce(DataFrame.unionByName, shards).select(
        F.concat(F.lit("u"), F.get_json_object("value", "$.author_id")).alias("id"),
        F.get_json_object("value", "$.text").alias("text"),
        "shard", "ord",
    )

    per_user = (
        tweets.join(users.select("id", "idx"), "id")
        .groupBy("idx")
        .agg(
            F.transform(
                F.array_sort(F.collect_list(F.struct("shard", "ord", "text"))),
                lambda t: t["text"],
            ).alias("tweets")
        )
    )

    (
        users.select("idx", "id", "description")
        .join(per_user, "idx", "left")
        .select(
            "idx", "id", "description",
            F.coalesce(F.col("tweets"), F.array().cast("array<string>")).alias("tweets"),
        )
        .write.format("delta").mode("overwrite").save(USER_TEXT_PATH)
    )

    with_tweets = (
        spark.read.format("delta").load(USER_TEXT_PATH).where(F.size("tweets") > 0).count()
    )
    print(f"  users with tweets: {with_tweets}")
    if with_tweets == 0:
        raise ValueError("user_text: no tweet author_id matched a user id")


def main() -> None:
    spark = create_spark("gold-to-pt")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    try:
        users = build_user_index(spark)
        print(f"Users: {users.count()}")
        users.select("id", "idx").write.format("delta").mode("overwrite").save(USER_INDEX_PATH)

        tensors = {}
        tensors.update(labels_and_splits(spark, users))
        tensors.update(edges(spark, users))
        tensors.update(properties(users))
        save_tensors(spark, tensors)

        user_text(spark, users)
    finally:
        spark.stop()

    print("Done. Gold -> .pt complete.")


if __name__ == "__main__":
    main()

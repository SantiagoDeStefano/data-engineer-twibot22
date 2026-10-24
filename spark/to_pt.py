"""Gold Delta -> BotRGCN input tensors (same outputs as preprocess_1.py)."""
from __future__ import annotations

import os
import tempfile

import numpy as np
import torch
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from modules.session import create_spark

GOLD = "s3a://gold"
PT_PATH = f"{GOLD}/pt"
USER_INDEX_PATH = f"{GOLD}/user_index"
USER_TEXT_PATH = f"{GOLD}/user_text"

MAX_TWEETS_PER_USER = 20
# preprocess_1.py measures account age against this date
REFERENCE_DATE = "2020-09-05"
DEFAULT_PROFILE_IMAGE = (
    "https://abs.twimg.com/sticky/default_profile_images/default_profile_normal.png"
)


def load(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.format("delta").load(f"{GOLD}/{name}")


def build_user_index(spark: SparkSession) -> DataFrame:
    users = load(spark, "users")
    indexed = users.withColumn("idx", F.row_number().over(Window.orderBy("id")) - 1)
    return indexed.cache()


def normalize_column(values: np.ndarray) -> np.ndarray:
    arr = values.astype(np.float32)
    std = np.nanstd(arr)
    if std > 0:
        arr = (arr - np.nanmean(arr)) / std
    else:
        arr = np.zeros_like(arr)
    return np.nan_to_num(arr).reshape(-1, 1)


def save_tensors(spark: SparkSession, tensors: dict[str, torch.Tensor]) -> None:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    fs = Path(PT_PATH).getFileSystem(conf)

    with tempfile.TemporaryDirectory() as tmp:
        for name, tensor in tensors.items():
            local = os.path.join(tmp, name)
            torch.save(tensor, local)
            fs.copyFromLocalFile(False, True, Path(local), Path(f"{PT_PATH}/{name}"))
            print(f"  wrote {PT_PATH}/{name} {tuple(tensor.shape)}")


def labels_and_splits(spark: SparkSession, users: DataFrame) -> dict[str, torch.Tensor]:
    print("Labels and splits ...")
    pdf = (
        users.select("id", "idx")
        .join(load(spark, "labels"), "id", "left")
        .join(load(spark, "splits"), "id", "left")
        .select(
            "idx",
            F.when(F.col("label") == "bot", 1).otherwise(0).alias("label"),
            F.coalesce(F.col("split"), F.lit("val")).alias("split"),
        )
        .toPandas()
        .sort_values("idx")
    )
    idx = pdf["idx"].to_numpy(np.int64)
    return {
        "label.pt": torch.from_numpy(pdf["label"].to_numpy(np.int64)),
        "train_idx.pt": torch.from_numpy(idx[(pdf["split"] == "train").to_numpy()]),
        "val_idx.pt": torch.from_numpy(idx[(pdf["split"] == "val").to_numpy()]),
        "test_idx.pt": torch.from_numpy(idx[(pdf["split"] == "test").to_numpy()]),
    }


def edges(spark: SparkSession, users: DataFrame) -> dict[str, torch.Tensor]:
    print("Edges ...")
    ids = users.select("id", "idx")
    pdf = (
        load(spark, "edges")
        .where(F.col("relation").isin("followers", "following"))
        .join(ids.withColumnRenamed("id", "source_id").withColumnRenamed("idx", "src"), "source_id")
        .join(ids.withColumnRenamed("id", "target_id").withColumnRenamed("idx", "tgt"), "target_id")
        .select(
            "src", "tgt",
            F.when(F.col("relation") == "followers", 0).otherwise(1).alias("etype"),
        )
        .toPandas()
    )
    edge_index = np.vstack([pdf["src"].to_numpy(np.int64), pdf["tgt"].to_numpy(np.int64)])
    return {
        "edge_index.pt": torch.from_numpy(edge_index),
        "edge_type.pt": torch.from_numpy(pdf["etype"].to_numpy(np.int64)),
    }


def properties(users: DataFrame) -> dict[str, torch.Tensor]:
    print("Num/cat properties ...")
    created = F.to_date(F.col("created_at").cast("timestamp"))
    pdf = (
        users.select(
            "idx",
            F.col("public_metrics.followers_count").alias("followers"),
            F.datediff(F.to_date(F.lit(REFERENCE_DATE)), created).alias("active_days"),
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
    cat = pdf[["protected", "verified", "default_profile_image"]].to_numpy(np.float32)
    return {
        "num_properties_tensor.pt": torch.from_numpy(num),
        "cat_properties_tensor.pt": torch.from_numpy(cat),
    }


def user_text(spark: SparkSession, users: DataFrame) -> None:
    print("User text (description + top tweets) ...")
    author = F.col("author_id").cast("string")
    uid = F.when(author.startswith("u"), author).otherwise(F.concat(F.lit("u"), author))
    recent = Window.partitionBy("uid").orderBy(F.col("created_at").desc(), F.col("id").desc())

    top_tweets = (
        load(spark, "tweets")
        .where(F.col("text").isNotNull() & (F.col("text") != ""))
        .select(uid.alias("uid"), "id", "created_at", "text")
        .withColumn("rn", F.row_number().over(recent))
        .where(F.col("rn") <= MAX_TWEETS_PER_USER)
        .groupBy("uid")
        .agg(F.collect_list("text").alias("tweets"))
    )

    result = (
        users.select("idx", "id", "description")
        .join(top_tweets, users["id"] == top_tweets["uid"], "left")
        .select(
            "idx", "id", "description",
            F.coalesce(F.col("tweets"), F.array().cast("array<string>")).alias("tweets"),
        )
    )
    result.write.format("delta").mode("overwrite").save(USER_TEXT_PATH)

    with_tweets = load(spark, "user_text").where(F.size("tweets") > 0).count()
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

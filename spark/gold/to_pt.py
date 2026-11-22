"""Gold Delta -> BotRGCN input tensors."""

from __future__ import annotations

import os
import tempfile

import numpy as np
import torch

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from config.spark_config import GOLD, create_spark

PT_PATH = f"{GOLD}/pt"

USER_INDEX_PATH = f"{GOLD}/user_index"
USER_TEXT_PATH = f"{GOLD}/user_text"
USER_TEXT_INDEXED_PATH = f"{GOLD}/user_text_indexed"


def load(spark: SparkSession, name: str) -> DataFrame:
  return (
    spark.read
    .format("delta")
    .load(f"{GOLD}/{name}")
  )


def build_user_index(spark: SparkSession) -> DataFrame:
  gold_users = load(spark, "user_features")

  if gold_users.filter(F.col("id").isNull()).limit(1).count():
    raise ValueError("user index: NULL user ID found")

  expected = gold_users.count()
  distinct_ids = gold_users.select("id").distinct().count()

  if expected == 0 or expected != distinct_ids:
    raise ValueError(
      f"user index: invalid users, "
      f"rows={expected}, distinct_ids={distinct_ids}"
    )

  users = (
    gold_users
    .withColumn(
      "idx",
      F.row_number().over(
        Window.orderBy(F.col("id").asc())
      ) - 1,
    )
    .cache()
  )

  return users


def normalize_column(a: np.ndarray) -> np.ndarray:
  arr = np.asarray(a, dtype=np.float32)

  valid = np.isfinite(arr)

  if not valid.any():
    return np.zeros((arr.size, 1), dtype=np.float32)

  mean = arr[valid].mean()
  std = arr[valid].std()

  normalized = np.zeros_like(arr, dtype=np.float32)

  if std > 0:
    normalized[valid] = (arr[valid] - mean) / std

  return normalized.reshape(-1, 1)


def edges(spark: SparkSession, users: DataFrame) -> dict[str, torch.Tensor]:
  print("Edges ...")

  gold_edges = load(spark, "edge")

  ids = users.select("id", "idx")

  source_ids = ids.select(
    F.col("id").alias("source_id"),
    F.col("idx").alias("src"),
  )

  target_ids = ids.select(
    F.col("id").alias("target_id"),
    F.col("idx").alias("tgt"),
  )

  pdf = (
    gold_edges
    .join(source_ids, "source_id", "inner")
    .join(target_ids, "target_id", "inner")
    .orderBy("src", "tgt", "etype")
    .select("src", "tgt", "etype")
    .toPandas()
  )

  if pdf.empty:
    raise ValueError("edges: no Gold edge matched a user")

  edge_index = np.vstack(
    (
      pdf["src"].to_numpy(np.int64),
      pdf["tgt"].to_numpy(np.int64),
    )
  )

  return {
    "edge_index.pt": torch.tensor(
      edge_index,
      dtype=torch.long,
    ),
    "edge_type.pt": torch.tensor(
      pdf["etype"].to_numpy(np.int64),
      dtype=torch.long,
    ),
  }


def properties(users: DataFrame) -> dict[str, torch.Tensor]:
  print("Num/cat properties ...")

  pdf = (
    users
    .select(
      "idx",
      "followers",
      "active_days",
      "screen_name_length",
      "following",
      "tweets",
      "protected",
      "verified",
      "default_profile_image",
    )
    .orderBy("idx")
    .toPandas()
  )

  num = np.concatenate(
    [
      normalize_column(pdf[column].to_numpy(np.float64))
      for column in [
        "followers",
        "active_days",
        "screen_name_length",
        "following",
        "tweets",
      ]
    ],
    axis=1,
  )

  cat = np.vstack(
    [
      pdf["protected"].to_numpy(np.float32),
      pdf["verified"].to_numpy(np.float32),
      pdf["default_profile_image"].to_numpy(np.float32),
    ]
  ).T

  return {
    "num_properties_tensor.pt": torch.from_numpy(num),
    "cat_properties_tensor.pt": torch.from_numpy(
      np.ascontiguousarray(cat)
    ),
  }


def save_tensors(spark: SparkSession, tensors: dict[str, torch.Tensor]) -> None:
  jvm = spark._jvm
  conf = spark._jsc.hadoopConfiguration()

  Path = jvm.org.apache.hadoop.fs.Path
  fs = Path(PT_PATH).getFileSystem(conf)

  with tempfile.TemporaryDirectory() as tmp:
    for name, tensor in tensors.items():

      local = os.path.join(tmp, name)
      torch.save(tensor, local)

      output = fs.create(
        Path(f"{PT_PATH}/{name}"),
        True,
      )

      try:
        with open(local, "rb") as file:
          while chunk := file.read(8 << 20):
            output.write(bytearray(chunk))
      finally:
          output.close()

      print(
        f"  wrote {PT_PATH}/{name} "
        f"{tuple(tensor.shape)}"
      )


def user_text(spark: SparkSession, users: DataFrame) -> None:
  print("User text ...")

  gold_text = (
    spark.read
    .format("delta")
    .load(USER_TEXT_PATH)
  )

  ids = users.select("id", "idx")

  expected = users.count()

  matched = (
    ids.select("id")
    .join(
      gold_text.select("id").distinct(),
      "id",
      "inner",
    )
    .count()
  )

  if expected != matched:
    raise ValueError(
      f"user_text: {matched} of {expected} users matched Gold user_text"
    )

  indexed_text = (
    ids
    .join(
      gold_text.select("id", "description", "tweets"),
      "id",
      "left",
    )
    .select(
      "idx",
      "id",
      "description",
      F.coalesce(
        F.col("tweets"),
        F.array().cast("array<string>"),
      ).alias("tweets"),
    )
    .orderBy("idx")
  )

  actual = indexed_text.count()

  if actual != expected:
    raise ValueError(
      f"user_text: expected {expected} rows, got {actual}"
    )

  (
    indexed_text.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(USER_TEXT_INDEXED_PATH)
  )

  with_tweets = (
    indexed_text
    .where(F.size("tweets") > 0)
    .count()
  )

  print(f"users with tweets: {with_tweets}")

  if with_tweets == 0:
    raise ValueError("user_text: no user has tweets")


def main() -> None:
  spark = create_spark("gold-to-pt")

  spark.conf.set(
    "spark.sql.execution.arrow.pyspark.enabled",
    "true",
  )

  try:
    users = build_user_index(spark)

    print(f"Users: {users.count()}")

    (
      users.select("id", "idx")
      .write
      .format("delta")
      .mode("overwrite")
      .save(USER_INDEX_PATH)
    )

    tensors = {}

    tensors.update(edges(spark, users))
    tensors.update(properties(users))

    save_tensors(spark, tensors)

    user_text(spark, users)

    users.unpersist()

  finally:
    spark.stop()

  print("Done. Gold Delta -> PyTorch complete.")


if __name__ == "__main__":
  main()
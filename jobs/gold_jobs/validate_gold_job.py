from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.spark_config import GOLD, SILVER, create_spark
from gold.edge import transformation_edges
from gold.text import MAX_TWEETS_PER_USER


def signature(df: DataFrame) -> list[tuple[str, str]]:
  return [
    (field.name, field.dataType.simpleString())
    for field in df.schema.fields
  ]


def ensure_required(
    df: DataFrame,
    fields: list[str],
    dataset: str,
) -> None:
  for name in fields:
    if name not in df.columns:
      raise ValueError(f"{dataset}: missing column {name}")

    invalid = F.col(name).isNull()

    if df.schema[name].dataType.simpleString() == "string":
      invalid = invalid | (F.trim(F.col(name)) == "")

    if df.filter(invalid).limit(1).count():
      raise ValueError(f"{dataset}: null/empty {name}")


def validate_user_output(
  silver_users: DataFrame,
  gold: DataFrame,
  dataset: str,
  required_columns: list[str],
) -> tuple[int, int]:
  
  missing = [
    name for name in required_columns
    if name not in gold.columns
  ]

  if missing:
    raise ValueError(f"{dataset}: missing columns {missing}")

  ensure_required(gold, ["id"], dataset)

  if signature(gold.select("id")) != signature(silver_users.select("id")):
    raise ValueError(f"{dataset}: user ID schema mismatch")

  silver_ids = silver_users.select("id").distinct()
  gold_ids = gold.select("id").distinct()

  expected = silver_ids.count()
  actual = gold.count()
  distinct = gold_ids.count()

  if expected == 0 or actual != expected or distinct != actual:
    raise ValueError(
      f"{dataset} count mismatch: expected={expected}, "
      f"actual={actual}, distinct={distinct}"
    )

  missing_users = (
    silver_ids
    .join(gold_ids, "id", "left_anti")
    .limit(1)
    .count()
  )

  if missing_users:
    raise ValueError(f"{dataset}: missing Silver users")

  return expected, actual


def validate_user_features(spark: SparkSession) -> None:
  silver_users = (
    spark.read.format("delta")
    .load(f"{SILVER}/user")
  )

  gold = (
    spark.read.format("delta")
    .load(f"{GOLD}/user_features")
  )

  required_columns = [
    "id",
    "username",
    "description",
    "followers",
    "following",
    "tweets",
    "listed",
    "active_days",
    "screen_name_length",
    "protected",
    "verified",
    "default_profile_image",
    "crawled_tweets",
    "retweet_ratio",
    "reply_ratio",
    "avg_likes",
    "avg_retweets",
    "distinct_sources",
    "event_timestamp",
  ]

  expected, actual = validate_user_output(
    silver_users,
    gold,
    "user_features",
    required_columns,
  )

  ensure_required(gold, ["event_timestamp"], "user_features")

  if gold.schema["event_timestamp"].dataType.simpleString() != "timestamp":
    raise ValueError("user_features: invalid event_timestamp type")

  print(
    f"GOLD USER FEATURES PASS | expected={expected}, gold={actual}"
  )


def validate_edges(spark: SparkSession) -> None:
  silver_edges = (
    spark.read.format("delta")
    .load(f"{SILVER}/edge")
  )

  silver_users = (
    spark.read.format("delta")
    .load(f"{SILVER}/user")
  )

  gold = (
    spark.read.format("delta")
    .load(f"{GOLD}/edge")
  )

  # Build expected Gold output using the existing transformation
  # localCheckpoint materializes the result: exceptAll on the raw plan hits a Spark optimizer bug
  # (dropDuplicates(subset) + exceptAll -> "Couldn't find etype#..." IllegalStateException).
  expected_edges = transformation_edges(silver_edges, silver_users).localCheckpoint()

  if signature(gold) != signature(expected_edges):
    raise ValueError("edge schema mismatch")

  ensure_required(
    gold,
    ["source_id", "target_id", "relation", "etype"],
    "edge",
  )

  # Compare the complete output, including duplicates and values
  missing = expected_edges.exceptAll(gold).limit(1).count()
  unexpected = gold.exceptAll(expected_edges).limit(1).count()

  if missing or unexpected:
    raise ValueError("edge: Gold data mismatch with Silver transformation")

  print(f"GOLD EDGE PASS | gold={gold.count()}")



def validate_user_text(spark: SparkSession) -> None:
  silver_users = (
    spark.read.format("delta")
    .load(f"{SILVER}/user")
  )

  gold = (
    spark.read.format("delta")
    .load(f"{GOLD}/user_text")
  )

  expected_schema = (
    signature(silver_users.select("id", "description"))
    + [("tweets", "array<string>")]
  )

  if signature(gold) != expected_schema:
    raise ValueError("user_text schema mismatch")

  expected, actual = validate_user_output(
    silver_users,
    gold,
    "user_text",
    ["id", "description", "tweets"],
  )

  ensure_required(gold, ["tweets"], "user_text")

  excessive_tweets = gold.filter(
    F.size("tweets") > MAX_TWEETS_PER_USER
  )

  if excessive_tweets.limit(1).count():
    raise ValueError("user_text: tweet limit exceeded")

  print(
    f"GOLD USER TEXT PASS | expected={expected}, "
    f"gold={actual}, max_tweets={MAX_TWEETS_PER_USER}"
  )


def main() -> None:
  spark = create_spark("validate_gold_job")

  try:
    validate_user_features(spark)
    validate_edges(spark)
    validate_user_text(spark)

    print("GOLD DATA QUALITY PASSED")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

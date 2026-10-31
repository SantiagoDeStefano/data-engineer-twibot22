from pyspark.sql import DataFrame, functions as F
from config.spark_config import BRONZE, SILVER, create_spark


def signature(df: DataFrame) -> list[tuple[str, str]]:
  return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


def ensure_required(df: DataFrame, fields: list[str], dataset: str) -> None:
  for name in fields:
    invalid = df.filter(F.col(name).isNull() | (F.trim(F.col(name)) == ""))
    if invalid.limit(1).count():
      raise ValueError(f"{dataset}: null/empty {name}")


def validate_users(spark) -> None:
  bronze = spark.read.format("delta").load(f"{BRONZE}/user")
  silver = spark.read.format("delta").load(f"{SILVER}/user")

  expected = bronze.select("id").distinct().count()
  actual = silver.count()

  if expected == 0 or actual != expected:
    raise ValueError(f"user count mismatch: expected {expected}, silver {actual}")
  if signature(silver) != signature(bronze):
    raise ValueError("user schema mismatch")
  
  ensure_required(silver, ["id"], "user")
  print(f"SILVER USER PASS | expected={expected}, silver={actual}")


def validate_tweets(spark) -> None:
  bronze = spark.read.format("delta").load(f"{BRONZE}/tweet")
  silver = spark.read.format("delta").load(f"{SILVER}/tweet")

  expected = bronze.select("id").distinct().count()
  actual = silver.count()

  if expected == 0 or actual != expected:
    raise ValueError(f"tweet count mismatch: expected {expected}, silver {actual}")
  if "user_id" in silver.columns:
    raise ValueError("tweet: user_id should have been removed")
  
  expected_sig = signature(bronze.drop("user_id"))
  if signature(silver) != expected_sig:
    raise ValueError("tweet schema mismatch")
  
  ensure_required(silver, ["id", "author_id"], "tweet")
  print(f"SILVER TWEET PASS | expected={expected}, silver={actual}")


def validate_edges(spark) -> None:
  bronze = spark.read.format("delta").load(f"{BRONZE}/edge")
  silver = spark.read.format("delta").load(f"{SILVER}/edge")

  following_count = bronze.filter(F.col("relation") == "following").count()

  if following_count == 0:
    raise ValueError("edge: no following relations in Bronze")
  
  relation_counts = {
    row["relation"]: row["count"]
    for row in silver.groupBy("relation").count().collect()
  }
  expected_total = 2 * following_count
  actual_total = sum(relation_counts.values())

  if relation_counts != {"following": following_count, "followers": following_count}:
    raise ValueError(f"edge relation count mismatch: {relation_counts}")
  if actual_total != expected_total:
    raise ValueError(f"edge total mismatch: expected {expected_total}, actual {actual_total}")
  if signature(silver) != signature(bronze.select("source_id", "relation", "target_id")):
    raise ValueError("edge schema mismatch")
  
  ensure_required(silver, ["source_id", "relation", "target_id"], "edge")
  print(f"SILVER EDGE PASS | following={following_count}, followers={following_count}, total={actual_total}")


def main() -> None:
  spark = create_spark("validate_silver_job")
  try:
    validate_users(spark)
    validate_tweets(spark)
    validate_edges(spark)
    print("SILVER DATA QUALITY PASSED")
  finally:
    spark.stop()

if __name__ == "__main__":
    main()

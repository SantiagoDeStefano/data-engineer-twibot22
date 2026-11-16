from config.spark_config import GOLD, SILVER, create_spark


def main():
  spark = create_spark("validate_gold_job")

  try:
    users = spark.read.format("delta").load(f"{SILVER}/user").count()
    for name in ["user_features", "user_text"]:
      n = spark.read.format("delta").load(f"{GOLD}/{name}").count()
      if n != users:
        raise ValueError(f"{name}: expected {users} rows, got {n}")
      print(f"GOLD {name} PASS | rows={n}")

    edges = spark.read.format("delta").load(f"{GOLD}/edge")
    if edges.filter("etype NOT IN (0, 1)").limit(1).count():
      raise ValueError("edge: etype must be 0 or 1")
    print(f"GOLD edge PASS | rows={edges.count()}")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

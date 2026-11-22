from config.spark_config import create_spark

from gold.to_pt import (
  USER_INDEX_PATH,
  build_user_index,
  edges,
  properties,
  save_tensors,
  user_text,
)

def main():
  spark = create_spark("gold_to_pt_job")

  users = None

  try:
    spark.conf.set(
      "spark.sql.execution.arrow.pyspark.enabled",
      "true",
    )

    users = build_user_index(spark)

    user_count = users.count()
    print(f"Users: {user_count}")

    (
      users
      .select("id", "idx")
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

    print("Gold to PyTorch job completed successfully.")

  finally:
    if users is not None:
      users.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()

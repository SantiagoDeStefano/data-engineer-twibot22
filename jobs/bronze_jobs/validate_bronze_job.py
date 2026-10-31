from config.spark_config import create_spark, BRONZE

from bronze.edge import read_edges, validate_edges
from bronze.tweet import read_tweets, validate_tweets
from bronze.user import read_users, validate_users

SOURCES = [
  ("edge", read_edges, validate_edges),
  ("tweet", read_tweets, validate_tweets),
  ("user", read_users, validate_users),
]

def main():
  spark = create_spark("validate_bronze_job")

  try:
    for name, reader, validator in SOURCES:
      print(f"\nValidating Bronze {name}...")

      # Read Crawled and Bronze
      crawled_df = reader(spark)

      bronze_df = (
        spark.read
        .format("delta")
        .load(f"{BRONZE}/{name}")
      )

      # 1. Row count reconciliation
      crawled_count = crawled_df.count()
      bronze_count = bronze_df.count()

      assert crawled_count > 0, (
        f"{name}: source is empty"
      )

      assert crawled_count == bronze_count, (
        f"{name}: Row count mismatch! "
        f"Crawled={crawled_count}, "
        f"Bronze={bronze_count}"
      )

      # 2. Schema validation
      def columns_and_types(df):
        return [
          (field.name, field.dataType.simpleString())
          for field in df.schema.fields
        ]

      assert (
        columns_and_types(crawled_df)
        == columns_and_types(bronze_df)
      ), f"{name}: Schema mismatch"

      # 3. Required field validation
      validator(bronze_df)

      print(
        f"{name}: PASS | "
        f"Crawled={crawled_count} | "
        f"Bronze={bronze_count}"
      )

    print("\nBRONZE DATA QUALITY PASSED")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

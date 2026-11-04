from config.spark_config import create_spark
from bronze.edge import read_edges, validate_edges, write_edges

def main():
  spark = create_spark("bronze_edge_job")

  try:
    # 1. Read raw data
    df = read_edges(spark)

    # 2. Validate
    validate_edges(df)

    # 3. Write Delta table
    write_edges(df)

    print("Bronze edge job completed successfully.")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

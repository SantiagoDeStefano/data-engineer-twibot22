from config.spark_config import create_spark
from gold.edge import read_edges, read_users, transformation_edges, write_edges

def main():
  spark = create_spark("gold_edge_job")

  try:
    df = transformation_edges(read_edges(spark), read_users(spark))
    write_edges(df)

    print("Gold edge job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

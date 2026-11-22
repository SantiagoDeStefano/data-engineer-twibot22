from config.spark_config import create_spark
from gold.edge import (
  read_edges,
  read_users,
  transformation_edges,
  write_edges,
)

def main():
  spark = create_spark("gold_edge_job")

  try:
    edges = read_edges(spark)
    users = read_users(spark)

    gold_edges = transformation_edges(edges, users)

    write_edges(gold_edges)

    print("Gold edge job completed successfully.")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

from config.spark_config import create_spark
from silver.edge import read_edges, transformation_edges, write_edges

def main():
  spark = create_spark("silver_edge_job")

  try:
    df = read_edges(spark)
    df = transformation_edges(df)
    write_edges(df)

    print("Silver edge job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main() 
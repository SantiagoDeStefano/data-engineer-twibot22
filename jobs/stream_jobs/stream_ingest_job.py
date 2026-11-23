from config.spark_config import create_spark
from stream.ingest import ingest

def main():
  spark = create_spark("stream_ingest_job")

  try:
    counts = ingest(spark)

    print(f"Stream ingest job completed successfully: {counts}")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

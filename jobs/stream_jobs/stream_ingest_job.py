from config.spark_config import create_spark
from stream.ingest import start

def main():
  spark = create_spark("stream_ingest_job")

  try:
    start(spark)  # runs until the driver pod is deleted

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

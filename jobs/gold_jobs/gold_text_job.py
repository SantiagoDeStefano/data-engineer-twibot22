from config.spark_config import create_spark
from gold.text import read_users, read_tweets, transformation_text, write_text

def main():
  spark = create_spark("gold_text_job")

  try:
    df = transformation_text(read_users(spark), read_tweets(spark))
    write_text(df)

    print("Gold text job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

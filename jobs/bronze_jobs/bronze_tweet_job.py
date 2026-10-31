from config.spark_config import create_spark
from bronze.tweet import read_tweets, validate_tweets, write_tweets

def main():
  spark = create_spark("bronze_tweet_job")

  try:
    # 1. Read raw tweets
    df = read_tweets(spark)

    # 2. Validate tweets
    validate_tweets(df)

    # 3. Write to Bronze Delta
    write_tweets(df)

    print("Bronze tweet job completed successfully.")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

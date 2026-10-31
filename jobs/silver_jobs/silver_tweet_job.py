from config.spark_config import create_spark
from silver.tweet import read_tweets, transformation_tweets, write_tweets

def main():
  spark = create_spark("silver_tweet_job")

  try:
    df = read_tweets(spark)
    df = transformation_tweets(df)
    write_tweets(df)

    print("Silver tweet job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main() 
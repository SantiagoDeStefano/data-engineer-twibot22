from config.spark_config import create_spark
from gold.text import (
  read_users,
  read_tweets,
  transformation_text,
  write_text,
)

def main():
  spark = create_spark("gold_text_job")

  try:
    users = read_users(spark)
    tweets = read_tweets(spark)

    user_text = transformation_text(users, tweets)

    write_text(user_text)

    print("Gold text job completed successfully.")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

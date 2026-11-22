from config.spark_config import create_spark
from gold.user import (
  read_users,
  read_tweets,
  transformation_users,
  write_users,
)

def main():
  spark = create_spark("gold_user_job")

  try:
    users = read_users(spark)
    tweets = read_tweets(spark)

    user_features = transformation_users(users, tweets)

    write_users(user_features)

    print("Gold user job completed successfully.")

  finally:
    spark.stop()


if __name__ == "__main__":
  main()

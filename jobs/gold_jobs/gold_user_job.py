from config.spark_config import create_spark
from gold.user import read_users, read_tweets, transformation_users, write_users

def main():
  spark = create_spark("gold_user_job")

  try:
    df = transformation_users(read_users(spark), read_tweets(spark))
    write_users(df)

    print("Gold user job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

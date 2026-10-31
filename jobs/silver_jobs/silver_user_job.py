from config.spark_config import create_spark
from silver.user import read_users, transformation_users, write_users

def main():
  spark = create_spark("silver_user_job")

  try:
    df = read_users(spark)
    df = transformation_users(df)
    write_users(df)

    print("Silver user job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main() 
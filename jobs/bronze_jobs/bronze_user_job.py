from config.spark_config import create_spark
from bronze.user import read_users, validate_users, write_users

def main():
  spark = create_spark("bronze_user_job")

  try:
    # 1. Read raw users
    df = read_users(spark)

    # 2. Validate users
    validate_users(df)

    # 3. Write to Bronze Delta
    write_users(df)

    print("Bronze user job completed successfully.")

  finally:
    spark.stop()

if __name__ == "__main__":
  main()

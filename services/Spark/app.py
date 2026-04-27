import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_unixtime,
    to_date,
    hour,
    dayofweek,
    count
)

APP_NAME = os.getenv("SPARK_APP_NAME", "BikeDataAggregation")
BUCKET = os.getenv("SPARK_S3_BUCKET", "raw-bike-data")
TIMESTAMP_COLUMN = os.getenv("SPARK_TIMESTAMP_COLUMN", "started_at")

JDBC_URL = os.getenv("JDBC_URL", "jdbc:postgresql://postgres:5432/mlwarehouse")
JDBC_USER = os.getenv("JDBC_USER", "mluser")
JDBC_PASSWORD = os.getenv("JDBC_PASSWORD", "mlpassword")
JDBC_TABLE = os.getenv("JDBC_TABLE", "aggregated_rides")


def build_spark():
    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    return spark


def main():
    spark = build_spark()

    # Read all CSV files from the raw bucket prefix
    input_path = f"s3a://{BUCKET}/trips/*.csv"
    print(f"Reading raw data from: {input_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )

    if TIMESTAMP_COLUMN not in df.columns:
        raise ValueError(
            f"Timestamp column '{TIMESTAMP_COLUMN}' not found. Available columns: {df.columns}"
        )
    
    df_clean = (
     df.withColumn(
         "event_ts",
         from_unixtime(col(TIMESTAMP_COLUMN).cast("double"))
        )
        .filter(col("event_ts").isNotNull())
        .withColumn("ride_date", to_date(col("event_ts")))
        .withColumn("ride_hour", hour(col("event_ts")))
        .withColumn("weekday", dayofweek(col("event_ts")))
    )

    result = (
        df_clean.groupBy("ride_date", "ride_hour", "weekday")
        .agg(count("*").alias("ride_count"))
    )

    print("Writing aggregated data to PostgreSQL")

    (
        result.write
        .mode("overwrite")
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", JDBC_TABLE)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .save()
    )

    print("Spark aggregation completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
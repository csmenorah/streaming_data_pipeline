import os  # Read configuration values from environment variables
from pyspark.sql import SparkSession  # Entry point for Spark SQL and batch DataFrame operations
from pyspark.sql.functions import (
    col,  # Reference a DataFrame column by name
    window,  # Group records into fixed-duration time windows
    count,  # Count non-null values in a column
    sum as _sum,  # Sum numeric column values (aliased to avoid shadowing Python's built-in sum)
    avg,  # Compute arithmetic mean of a numeric column
    countDistinct,  # Count distinct non-null values in a column
    date_trunc,  # Truncate a timestamp to a specified granularity (e.g., day)
    current_timestamp  # Return the current Spark processing timestamp
)

# Load local .env file when running outside Docker; inside the spark:latest container,
# python-dotenv is not installed and docker-compose injects environment variables directly.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# --- Floci S3 & Delta Lake Configuration ---
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "test")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
AWS_DEFAULT_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

SILVER_PATH = os.getenv("SILVER_PATH", "s3a://delta-lake/silver/ecom_events")
GOLD_HOURLY_METRICS_PATH = os.getenv(
    "GOLD_HOURLY_METRICS_PATH", "s3a://delta-lake/gold/hourly_sales_metrics"
)
GOLD_USER_FUNNEL_PATH = os.getenv(
    "GOLD_USER_FUNNEL_PATH", "s3a://delta-lake/gold/daily_user_funnel"
)


def create_spark_session() -> SparkSession:
    """Configures Spark 4.3 with Delta Lake 4.5 and Floci (S3A / AWS SDK v2) dependencies."""
    return (
        SparkSession.builder
        .appName("GoldBatchAggregator")
        # Package dependencies matched to PySpark 4.3.0 (Scala 2.13, Hadoop 3.5.0) and Delta Spark 4.5.0
        # Exclude the monolithic ~600MB AWS SDK bundle in favor of lightweight modular S3/HTTP artifacts
        .config("spark.jars.excludes", "software.amazon.awssdk:bundle,org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api")
        .config("spark.jars.packages",
                "io.delta:delta-spark_4.3_2.13:4.5.0,"
                "org.apache.hadoop:hadoop-aws:3.5.0,"
                "software.amazon.awssdk:s3:2.35.4,"
                "software.amazon.awssdk:s3-transfer-manager:2.35.4,"
                "software.amazon.awssdk:sts:2.35.4,"
                "software.amazon.awssdk:apache-client:2.35.4,"
                "software.amazon.awssdk:url-connection-client:2.35.4,"
                "software.amazon.awssdk:netty-nio-client:2.35.4")
        # Delta Lake SQL extensions and catalog
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Floci Local AWS S3 Configuration for the Hadoop 3.5 S3A (AWS SDK v2) connector
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", AWS_DEFAULT_REGION)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY_ID)
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def compute_gold_metrics():
    """Read cleansed Silver Delta records from Floci S3 and build Gold analytics marts."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("🏆 Starting Gold Layer Batch Aggregations...")

    try:
        # Read Silver Delta Table from Floci S3
        silver_df = spark.read.format("delta").load(SILVER_PATH)

        # -------------------------------------------------------------------------
        # 1. Hourly Revenue & Event Metrics Mart
        # -------------------------------------------------------------------------
        hourly_metrics_df = (
            silver_df
            .groupBy(
                window(col("event_timestamp"), "1 hour").alias("time_window"),
                col("device_type")
            )
            .agg(
                count("event_id").alias("total_events"),
                countDistinct("user_id").alias("unique_users"),
                _sum(col("amount")).alias("total_revenue"),
                avg(col("amount")).alias("avg_order_value")
            )
            .select(
                col("time_window.start").alias("window_start"),
                col("time_window.end").alias("window_end"),
                col("device_type"),
                col("total_events"),
                col("unique_users"),
                col("total_revenue"),
                col("avg_order_value"),
                current_timestamp().alias("processed_at")
            )
        )

        # Overwrite Gold Mart in Floci S3 (Batch Sync)
        hourly_metrics_df.write.format("delta") \
            .mode("overwrite") \
            .save(GOLD_HOURLY_METRICS_PATH)

        print(f"✅ Written Hourly Sales Metrics to: {GOLD_HOURLY_METRICS_PATH}")

        # -------------------------------------------------------------------------
        # 2. Daily Behavioral Funnel Mart
        # -------------------------------------------------------------------------
        daily_funnel_df = (
            silver_df
            .withColumn("event_date", date_trunc("day", col("event_timestamp")))
            .groupBy("event_date", "user_id")
            .agg(
                count(col("event_type")).alias("total_actions"),
                _sum(col("amount")).alias("user_daily_spend")
            )
            .groupBy("event_date")
            .agg(
                countDistinct("user_id").alias("active_users"),
                _sum("user_daily_spend").alias("gross_daily_revenue")
            )
            .select(
                col("event_date"),
                col("active_users"),
                col("gross_daily_revenue"),
                current_timestamp().alias("updated_at")
            )
        )

        daily_funnel_df.write.format("delta") \
            .mode("overwrite") \
            .save(GOLD_USER_FUNNEL_PATH)

        print(f"✅ Written Daily User Funnel Metrics to: {GOLD_USER_FUNNEL_PATH}")
    finally:
        # Shut down the SparkSession cleanly once batch writes complete
        spark.stop()


if __name__ == "__main__":
    compute_gold_metrics()
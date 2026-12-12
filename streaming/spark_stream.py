import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    to_timestamp,
    when,
    expr
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

load_dotenv()

# --- Configuration Environment Variables ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecom_events")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "test")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
AWS_DEFAULT_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://delta-lake/bronze/ecom_events")
SILVER_PATH = os.getenv("SILVER_PATH", "s3a://delta-lake/silver/ecom_events")
CHECKPOINT_BRONZE = os.getenv("CHECKPOINT_BRONZE", "s3a://delta-lake/checkpoints/bronze")
CHECKPOINT_SILVER = os.getenv("CHECKPOINT_SILVER", "s3a://delta-lake/checkpoints/silver")

# Define Inbound JSON Schema
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("device_type", StringType(), True),
    StructField("timestamp", StringType(), True)
])


def create_spark_session() -> SparkSession:
    """Configures Spark with Kafka, Delta Lake, and MinIO S3 dependencies."""
    return (
        SparkSession.builder
        .appName("EComMedallionStreamingPipeline")
        # Package dependencies: Spark Kafka Connector & Delta Lake Core
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4")
        # Delta Lake Extensions
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3 / MinIO Configuration
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY_ID)
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def process_medallion_pipeline():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("⚡ Spark Session established. Listening for Kafka events...")

    # -------------------------------------------------------------------------
    # 1. BRONZE LAYER: Raw Ingestion from  Kafka
    # -------------------------------------------------------------------------
    kafka_raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # Ingest raw payload as byte string with operational ingest metadata
    bronze_df = kafka_raw_df.select(
        col("value").cast("string").alias("raw_payload"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition"),
        current_timestamp().alias("ingested_at")
    )

    # Write Stream to Bronze Delta Lake
    bronze_query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_BRONZE)
        .start(BRONZE_PATH)
    )
    print(f"📦 Streaming Raw Payload to Bronze Zone: {BRONZE_PATH}")

    # -------------------------------------------------------------------------
    # 2. SILVER LAYER: Parsing, Validation & Cleansing
    # -------------------------------------------------------------------------
    parsed_df = bronze_df.select(
        from_json(col("raw_payload"), EVENT_SCHEMA).alias("data"),
        col("ingested_at")
    ).select("data.*", "ingested_at")

    # Apply Quality Guardrails & Cleaning:
    # - Filter out corrupted/null event_types injected by the producer
    # - Replace invalid negative amounts with 0.0
    # - Cast string timestamp to TimestampType
    silver_df = (
        parsed_df
        .filter(col("event_type").isNotNull() & col("event_id").isNotNull())
        .withColumn("event_timestamp", to_timestamp(col("timestamp")))
        .withColumn("amount", when(col("amount") < 0, 0.0).otherwise(col("amount")))
        .drop("timestamp")
    )

    # Write Stream to Silver Delta Lake
    silver_query = (
        silver_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_SILVER)
        .start(SILVER_PATH)
    )
    print(f"✨ Streaming Cleansed Records to Silver Zone: {SILVER_PATH}")

    # Keep active streams running until interrupted
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    process_medallion_pipeline()
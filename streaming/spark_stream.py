import os  # Read configuration values from environment variables
from pyspark.sql import SparkSession  # Entry point for Spark SQL and Structured Streaming
from pyspark.sql.functions import (
    col,  # Reference a DataFrame column by name
    from_json,  # Parse a JSON string column into a structured column using a schema
    current_timestamp,  # Return the current Spark processing timestamp
    to_timestamp,  # Convert a formatted date/time string into a Spark TimestampType
    when,  # Apply conditional column transformations (similar to SQL CASE WHEN)
    expr  # Evaluate arbitrary Spark SQL expressions on columns
)
from pyspark.sql.types import (
    StructType,  # Define a composite schema made of named fields
    StructField,  # Define a single field (name, data type, nullability) inside a StructType
    StringType,  # Spark SQL string data type
    DoubleType  # Spark SQL double-precision floating-point data type
)

# Load local .env file when running outside Docker; inside the spark:latest container,
# python-dotenv is not installed and docker-compose injects environment variables directly.
try:
    from dotenv import load_dotenv  # Optional helper for local .env loading
    load_dotenv()  # Populate os.environ without overriding existing container env vars
except ImportError:
    pass

# --- Configuration Environment Variables ---
# Kafka broker connection string and topic to consume events from
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecom_events")

# S3-compatible object storage (e.g., LocalStack or MinIO) endpoint, credentials, and region
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "test")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
AWS_DEFAULT_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

# Delta Lake output table locations for the Bronze (raw) and Silver (cleansed) medallion zones
BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://delta-lake/bronze/ecom_events")
SILVER_PATH = os.getenv("SILVER_PATH", "s3a://delta-lake/silver/ecom_events")
# Checkpoint directories where Spark stores stream offsets and state for fault-tolerant recovery
CHECKPOINT_BRONZE = os.getenv("CHECKPOINT_BRONZE", "s3a://delta-lake/checkpoints/bronze")
CHECKPOINT_SILVER = os.getenv("CHECKPOINT_SILVER", "s3a://delta-lake/checkpoints/silver")

# Define Inbound JSON Schema expected in each Kafka message payload (True = field is nullable)
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),  # Unique UUID identifying the event
    StructField("user_id", StringType(), True),  # Customer identifier
    StructField("event_type", StringType(), True),  # Action type (e.g., page_view, purchase)
    StructField("amount", DoubleType(), True),  # Monetary amount associated with the event
    StructField("device_type", StringType(), True),  # Client platform (iOS, Android, Desktop)
    StructField("timestamp", StringType(), True)  # Event creation time as an ISO-8601 string
])


def create_spark_session() -> SparkSession:
    """Configures Spark 4.3 with Kafka, Delta Lake 4.5, and S3-compatible (Floci/LocalStack/MinIO) dependencies."""
    return (
        SparkSession.builder
        # Name displayed in the Spark UI and logs
        .appName("EComMedallionStreamingPipeline")
        # Package dependencies matched to PySpark 4.3.0 (Scala 2.13, Hadoop 3.5.0) and Delta Spark 4.5.0:
        # - Spark Kafka Structured Streaming connector (Scala 2.13 / Spark 4.3.0)
        # - Delta Lake Core for Spark 4.3 / Scala 2.13
        # - Hadoop AWS S3A connector (Hadoop 3.5.0) + lightweight modular AWS SDK v2 artifacts (excluding the ~600MB bundle)
        .config("spark.jars.excludes", "software.amazon.awssdk:bundle,org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,"
                "io.delta:delta-spark_4.3_2.13:4.5.0,"
                "org.apache.hadoop:hadoop-aws:3.5.0,"
                "software.amazon.awssdk:s3:2.35.4,"
                "software.amazon.awssdk:s3-transfer-manager:2.35.4,"
                "software.amazon.awssdk:sts:2.35.4,"
                "software.amazon.awssdk:apache-client:2.35.4,"
                "software.amazon.awssdk:url-connection-client:2.35.4,"
                "software.amazon.awssdk:netty-nio-client:2.35.4")
        # Enable Delta Lake SQL extensions (ACID transactions, schema evolution, time travel)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # Register Delta Lake as the default Spark SQL catalog implementation
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3 / Floci / MinIO / LocalStack Configuration for the Hadoop 3.5 S3A (AWS SDK v2) connector
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)  # Custom S3 endpoint URL
        .config("spark.hadoop.fs.s3a.endpoint.region", AWS_DEFAULT_REGION)  # Explicit region required by AWS SDK v2
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")  # Use static access/secret key auth
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY_ID)  # S3 access key
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)  # S3 secret key
        .config("spark.hadoop.fs.s3a.path.style.access", "true")  # Use path-style URLs (required for Floci/LocalStack/MinIO)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")  # Use S3A filesystem driver
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")  # Disable SSL for local HTTP S3 endpoints
        # Return an existing SparkSession or instantiate a new one with these settings
        .getOrCreate()
    )


def process_medallion_pipeline():
    """Run the Bronze (raw ingestion) and Silver (cleansed) Spark Structured Streaming queries."""
    # Initialize the Spark session configured for Kafka, Delta Lake, and S3A
    spark = create_spark_session()
    # Reduce verbose Spark INFO logs so only warnings and errors appear in the console
    spark.sparkContext.setLogLevel("WARN")
    print("⚡ Spark Session established. Listening for Kafka events...")

    # -------------------------------------------------------------------------
    # 1. BRONZE LAYER: Raw Ingestion from Kafka
    # -------------------------------------------------------------------------
    # Subscribe to the Kafka topic as an unbounded streaming DataFrame
    kafka_raw_df = (
        spark.readStream
        .format("kafka")  # Use the Spark-Kafka structured streaming connector
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)  # Kafka broker address(es)
        .option("subscribe", KAFKA_TOPIC)  # Topic name to consume messages from
        .option("startingOffsets", "latest")  # Read only new events arriving after stream startup
        .load()  # Materialize the streaming DataFrame (columns: key, value, topic, partition, offset, timestamp)
    )

    # Ingest raw payload as UTF-8 string along with operational Kafka & ingestion metadata
    bronze_df = kafka_raw_df.select(
        col("value").cast("string").alias("raw_payload"),  # Decode Kafka binary value bytes into JSON text
        col("offset").alias("kafka_offset"),  # Preserve Kafka message offset for auditing/traceability
        col("partition").alias("kafka_partition"),  # Preserve Kafka partition number
        current_timestamp().alias("ingested_at")  # Stamp when Spark ingested the record
    )

    # Start a streaming sink writing raw records in append mode to the Bronze Delta Lake table
    bronze_query = (
        bronze_df.writeStream
        .format("delta")  # Store output in ACID-compliant Delta Lake format
        .outputMode("append")  # Append only newly arriving rows per micro-batch
        .option("checkpointLocation", CHECKPOINT_BRONZE)  # Track offsets/state for fault-tolerant restarts
        .start(BRONZE_PATH)  # Launch the background streaming query targeting the Bronze path
    )
    print(f"📦 Streaming Raw Payload to Bronze Zone: {BRONZE_PATH}")

    # -------------------------------------------------------------------------
    # 2. SILVER LAYER: Parsing, Validation & Cleansing
    # -------------------------------------------------------------------------
    # Parse the JSON string into a nested struct using EVENT_SCHEMA, then flatten its fields to top-level columns
    parsed_df = bronze_df.select(
        from_json(col("raw_payload"), EVENT_SCHEMA).alias("data"),  # Deserialize raw JSON string into typed struct
        col("ingested_at")  # Carry forward the Bronze ingestion timestamp
    ).select("data.*", "ingested_at")  # Expand all fields inside `data` alongside `ingested_at`

    # Apply Quality Guardrails & Cleaning:
    # - Filter out corrupted/null event_types or event_ids injected by the producer
    # - Convert the raw ISO-8601 string timestamp to a native Spark TimestampType column
    # - Replace invalid negative amounts (e.g., -999.0) with 0.0
    # - Drop the redundant raw string timestamp column
    silver_df = (
        parsed_df
        .filter(col("event_type").isNotNull() & col("event_id").isNotNull())
        .withColumn("event_timestamp", to_timestamp(col("timestamp")))
        .withColumn("amount", when(col("amount") < 0, 0.0).otherwise(col("amount")))
        .drop("timestamp")
    )

    # Start a second streaming sink writing validated, cleansed records to the Silver Delta Lake table
    silver_query = (
        silver_df.writeStream
        .format("delta")  # Store cleansed output in Delta Lake format
        .outputMode("append")  # Append each micro-batch of valid records
        .option("checkpointLocation", CHECKPOINT_SILVER)  # Maintain independent checkpoint state for Silver
        .start(SILVER_PATH)  # Launch the background streaming query targeting the Silver path
    )
    print(f"✨ Streaming Cleansed Records to Silver Zone: {SILVER_PATH}")

    # Block the main thread so both Bronze and Silver streams continue running until stopped or terminated
    spark.streams.awaitAnyTermination()


# Run the streaming pipeline only when this script is executed directly (not imported as a module)
if __name__ == "__main__":
    process_medallion_pipeline()
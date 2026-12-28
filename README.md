# Real-Time E-Commerce Event Streaming & Analytics Platform

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-E25A1C.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1.0-00ADEE.svg)](https://delta.io/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20.svg)](https://kafka.apache.org/)

A production-style real-time event streaming and lakehouse architecture built using **PySpark Streaming**, **Apache Kafka (KRaft)**, **Delta Lake**, **Floci (Local AWS S3)**, and **Apache Airflow**.

This platform ingests high-throughput synthetic e-commerce clickstream events, processes them via a **Medallion Architecture** (Bronze → Silver → Gold), routes malformed records to a Dead-Letter Queue (DLQ), enforces schema guardrails, and exports production-ready analytics marts orchestrated by Airflow.

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    %% Source & Streaming Ingestion
    subgraph Ingestion ["1. Event Generation & Streaming Ingestion"]
        A["Python Producer<br/><i>(Faker + Synthetic Events)</i>"] -->|JSON Events| B["Apache Kafka Broker<br/><i>(Topic: ecom_events)</i>"]
        A -.->|Malformed JSON| DLQ["Dead-Letter Queue<br/><i>(Topic: ecom_events_dlq)</i>"]
        B -->|Live Stream| C["PySpark Structured Streaming<br/><i>(spark_stream.py)</i>"]
    end

    %% Storage & Medallion Lakehouse
    subgraph Lakehouse ["2. Delta Lakehouse on Floci (Local AWS S3)"]
        C -->|Raw Ingest + Metadata| D[("Bronze Layer<br/><i>bronze/ecom_events</i>")]
        C -->|Cleansed & Validated| E[("Silver Layer<br/><i>silver/ecom_events</i>")]
    end

    %% Orchestration & Analytics
    subgraph Processing ["3. Orchestration & Gold Layer Aggregations"]
        F["Apache Airflow DAG<br/><i>(Hourly Orchestrator)</i>"] -->|1. Health Checks| B
        F -->|2. Verify Active Streams| C
        F -->|3. Trigger Batch Aggregation| G["PySpark / dbt Batch Processor<br/><i>(gold_agg_batch.py)</i>"]
        E -->|Read Silver Table| G
        G -->|Write Analytics Marts| H[("Gold Layer<br/><i>hourly_sales & daily_funnel</i>")]
    end

    %% Visualization
    subgraph Observability ["4. Monitoring & Visualization"]
        I["Kafka Console UI<br/><i>(Port 8080)</i>"] .-> B
        J["Floci S3 API<br/><i>(Port 4566)</i>"] .-> Lakehouse
        K["Airflow Web UI<br/><i>(Port 8081)</i>"] .-> F
    end
```

---

## 📁 Project Structure

```text
streaming_data_pipeline/
├── docker-compose.yml          # Kafka (KRaft), Redpanda Console, Floci S3, Floci UI & Spark 4.3 on a bridge network
├── pyproject.toml              # Python project metadata and dependencies (managed with uv)
├── uv.lock                     # Locked dependency versions
├── .env                        # Local environment variables for Kafka, Floci S3, and Delta paths
├── producer/
│   └── event_producer.py       # Synthetic e-commerce clickstream Kafka producer (with 5% corrupted events)
├── streaming/
│   ├── spark_stream.py         # PySpark Structured Streaming job (Kafka -> Bronze -> Silver Delta tables)
│   └── gold_agg_batch.py       # PySpark batch aggregation job (Silver -> Gold analytics marts)
└── storage/
    └── floci_data/             # Persistent local volume backing Floci's S3 object storage
```

---

## 🧩 Pipeline Components & Medallion Architecture

### 1. Event Producer (`producer/event_producer.py`)
Generates synthetic e-commerce clickstream events using `Faker` and publishes UTF-8 JSON payloads to the `ecom_events` Kafka topic (keyed by `user_id`) at a configurable rate (default: **2 events/second**).

Each event follows this schema:
```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "user_id": "usr_4821",
  "event_type": "purchase",
  "amount": 149.99,
  "device_type": "Desktop",
  "timestamp": "2026-12-28T10:15:30.123456+00:00"
}
```
- **Supported `event_type` values:** `page_view`, `add_to_cart`, `purchase`, `checkout_error`
- **Chaos / Quality Testing:** ~5% of events are intentionally corrupted (`event_type: null`, `amount: -999.0`) to exercise downstream validation and cleansing guardrails.

### 2. Bronze & Silver Streaming (`streaming/spark_stream.py`)
Runs inside the `spark-streaming` Docker container (`spark:latest`, Spark 4.3 / Scala 2.13 / Delta Lake 4.5 / Hadoop 3.5 S3A) via `spark-submit`:
- **Bronze Layer (`s3a://delta-lake/bronze/ecom_events`):** Ingests raw Kafka payloads verbatim as UTF-8 strings alongside `kafka_offset`, `kafka_partition`, and `ingested_at` metadata in Delta Lake append mode with checkpointing (`s3a://delta-lake/checkpoints/bronze`).
- **Silver Layer (`s3a://delta-lake/silver/ecom_events`):** Parses the JSON string against `EVENT_SCHEMA`, filters out records with null `event_type` or `event_id`, casts `timestamp` to Spark `TimestampType` (`event_timestamp`), clamps negative `amount` values to `0.0`, and writes cleansed Delta records with checkpointing (`s3a://delta-lake/checkpoints/silver`).

### 3. Gold Layer Batch Aggregations (`streaming/gold_agg_batch.py`)
Reads the Silver Delta table from Floci S3 and computes two overwrite-mode business analytics marts:
- **Hourly Sales Metrics (`s3a://delta-lake/gold/hourly_sales_metrics`):** 1-hour windowed aggregations by `device_type` (`total_events`, `unique_users`, `total_revenue`, `avg_order_value`, `processed_at`).
- **Daily User Funnel (`s3a://delta-lake/gold/daily_user_funnel`):** Daily active user and revenue rollups (`event_date`, `active_users`, `gross_daily_revenue`, `updated_at`).

---

## 🐳 Docker Services, Networking & Ports

All containers communicate over a shared Docker bridge network named **`streaming-net`**.

| Service | Container Name | Image | Host Port(s) | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `kafka` | `kafka` | `confluentinc/cp-kafka:latest` | `9092` | Kafka broker in KRaft mode (`kafka:29092` internal, `localhost:9092` host) |
| `console` | `kafka-console` | `docker.redpanda.com/redpandadata/console:v2.4.3` | `8080` | Redpanda Console Web UI (`http://localhost:8080`) |
| `floci` | `floci` | `floci/floci:latest` | `4566` | Local AWS S3 emulator API (`http://floci:4566` internal, `http://localhost:4566` host) |
| `floci-ui` | `floci-ui` | `floci/floci-ui:latest` | `4500` | Floci Web Console (`http://localhost:4500`) |
| `spark` | `spark-streaming` | `spark:latest` | `4040` | Containerized Spark 4.3 engine running `spark_stream.py` (`http://localhost:4040`) |

> **Note:** Spark runs entirely inside Docker (`./streaming` is bind-mounted to `/opt/spark/work-dir/streaming`), so **no local Java or Spark installation is required** on your host machine.

---

## ✅ Prerequisites

- **Docker** and **Docker Compose** (v2+)
- **Python 3.13+** and **[uv](https://docs.astral.sh/uv/)** (for running the host-side event producer)

---

## ⚙️ Configuration (`.env`)

Default configuration is stored in `.env` at the project root:

```dotenv
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=ecom_events

# Floci S3 Configuration
S3_ENDPOINT=http://localhost:4566
AWS_ACCESS_KEY_ID=test
AWS_SECRET_ACCESS_KEY=test
AWS_DEFAULT_REGION=us-east-1

BRONZE_PATH=s3a://delta-lake/bronze/ecom_events
SILVER_PATH=s3a://delta-lake/silver/ecom_events
CHECKPOINT_BRONZE=s3a://delta-lake/checkpoints/bronze
CHECKPOINT_SILVER=s3a://delta-lake/checkpoints/silver
```

Inside `docker-compose.yml`, the `spark` service loads `.env` via `env_file` and automatically overrides `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` and `S3_ENDPOINT=http://floci:4566` so container-to-container calls route over `streaming-net`.

---

## 🚀 Getting Started

### 1. Install Python Dependencies (for the Producer)
```bash
uv sync
```

### 2. Start the Infrastructure & Spark Streaming Container
```bash
docker compose up -d
```
Verify all containers are running:
```bash
docker compose ps
```

### 3. Create the S3 Bucket in Floci & Verify the Kafka Topic
Create the `delta-lake` S3 bucket in Floci (either through the Floci UI at `http://localhost:4500` or via `curl`):
```bash
curl -X PUT http://localhost:4566/delta-lake
```
*(Optional)* Pre-create the `ecom_events` topic with `cleanup.policy=delete` (if not auto-created on first produce):
```bash
docker exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic ecom_events \
  --partitions 1 \
  --replication-factor 1 \
  --config cleanup.policy=delete
```

### 4. Start the Event Producer
Run the synthetic event producer from your host machine:
```bash
uv run --no-sync python ./producer/event_producer.py
```
Press `Ctrl+C` at any time to flush pending messages and stop the producer cleanly.

### 5. Monitor the Streaming Pipeline
- **Spark Streaming Logs:**
  ```bash
  docker compose logs -f spark
  ```
  *(On the first startup, `spark-submit` downloads Kafka, Delta Lake, Hadoop AWS, and AWS SDK v2 JARs from Maven Central into `/tmp/.ivy2`, which takes ~30–60 seconds.)*
- **Redpanda Console (Kafka Topics & Live Messages):** `http://localhost:8080`
- **Floci Web UI (Inspect Bronze/Silver/Gold S3 Objects):** `http://localhost:4500`
- **Spark Driver Web UI (Active Micro-Batches & SQL Metrics):** `http://localhost:4040`

### 6. Run Gold Layer Batch Aggregations
Once Silver records have been written to Floci, run the Gold batch aggregator inside the running `spark` container:
```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[*] \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --exclude-packages software.amazon.awssdk:bundle,org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api \
  --packages io.delta:delta-spark_4.3_2.13:4.5.0,org.apache.hadoop:hadoop-aws:3.5.0,software.amazon.awssdk:s3:2.35.4,software.amazon.awssdk:s3-transfer-manager:2.35.4,software.amazon.awssdk:sts:2.35.4,software.amazon.awssdk:apache-client:2.35.4,software.amazon.awssdk:url-connection-client:2.35.4,software.amazon.awssdk:netty-nio-client:2.35.4 \
  /opt/spark/work-dir/streaming/gold_agg_batch.py
```

---

## 🧹 Stopping & Resetting

Stop all containers (preserving Floci data in `./storage/floci_data`):
```bash
docker compose down
```
To completely reset the local S3 lakehouse and checkpoints, remove `./storage/floci_data` after stopping the stack and recreate the `delta-lake` bucket on next startup.

---

## 🛠️ Troubleshooting

- **Redpanda Console shows an empty `ecom_events` topic:**
  Check that `ecom_events` uses `cleanup.policy=delete` (not `compact`, which rejects keyless messages). You can inspect and fix it with:
  ```bash
  docker exec kafka kafka-configs --bootstrap-server kafka:29092 \
    --entity-type topics --entity-name ecom_events \
    --alter --add-config cleanup.policy=delete
  ```
- **Spark fails writing to `s3a://delta-lake/...` with `NoSuchBucket`:**
  Make sure the `delta-lake` bucket has been created in Floci (`curl -X PUT http://localhost:4566/delta-lake` or via `http://localhost:4500`), then restart Spark (`docker compose restart spark`).
- **`uv run` times out waiting for a lock on `pyspark`:**
  Another `uv` process may be downloading/building the large `pyspark` wheel. Wait for it to finish, or pass `--no-sync` (`uv run --no-sync python ./producer/event_producer.py`) once `.venv` is already synced.

---

## 📄 License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
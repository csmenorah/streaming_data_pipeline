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
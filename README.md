# Real-Time Financial Transaction Analytics Platform

![Project Overview](images/project-overview.png)

End-to-end big data pipeline for processing financial transactions at scale using **PySpark**, **Spark SQL**, **Spark Structured Streaming**, **Kafka**, and **Hive metastore** — orchestrated with **Apache Airflow** and containerized with **Docker Compose**.

Built to mirror production patterns used in financial services for fraud detection, transaction analytics, and regulatory reporting.

---

## Architecture

```
                    ┌──────────────────────────────────────────┐
                    │         Data Generator (Python)          │
                    │  Synthetic financial transactions (CSV)  │
                    │  + Real-time event stream → Kafka        │
                    └─────────────┬──────────────┬─────────────┘
                                  │              │
                  ┌───────────────┘              └────────────────┐
                  ▼                                                ▼
        ┌──────────────────┐                          ┌──────────────────────┐
        │  Batch ETL Job   │                          │   Kafka Topic        │
        │  (PySpark)       │                          │  transactions-raw    │
        │                  │                          └──────────┬───────────┘
        │  - Read raw CSV  │                                     │
        │  - Clean/enrich  │                                     ▼
        │  - Partition by  │                          ┌──────────────────────┐
        │    date/region   │                          │  Structured          │
        │  - Write Parquet │                          │  Streaming Job       │
        └────────┬─────────┘                          │  (PySpark)           │
                 │                                    │                      │
                 ▼                                    │  - Window aggs       │
        ┌──────────────────┐                          │  - Fraud detection   │
        │  Hive Metastore  │◄─────────────────────────┤  - Watermarking      │
        │  (Parquet + ORC) │                          │  - Stateful ops      │
        │  Partitioned     │                          └──────────────────────┘
        └────────┬─────────┘
                 │
                 ▼
        ┌──────────────────┐
        │  Spark SQL       │
        │  Analytics       │
        │  (HiveQL)        │
        │                  │
        │  - Window fns    │
        │  - Joins         │
        │  - Aggregations  │
        └──────────────────┘

                 ▲
                 │ Orchestrated by
        ┌────────┴─────────┐
        │  Apache Airflow  │
        │  (DAG: daily)    │
        └──────────────────┘
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | Apache Spark 3.5 (PySpark) |
| Storage | HDFS-style Parquet + ORC, partitioned |
| Metastore | Hive metastore (embedded Derby) |
| Streaming | Spark Structured Streaming + Kafka |
| Messaging | Apache Kafka + Zookeeper |
| Orchestration | Apache Airflow 2.x |
| Container | Docker + Docker Compose |
| Language | Python 3.10, SQL (HiveQL) |

---

## What This Project Demonstrates

### Hadoop / Spark Ecosystem
- **HDFS-style storage**: Partitioned Parquet and ORC files (the same storage model HDFS uses for distributed datasets)
- **YARN-equivalent execution**: Spark standalone cluster (master + worker) via Docker
- **Hive metastore**: Catalog-backed tables, partitioning, table statistics
- **Spark Core**: RDD operations for low-level transformations
- **Spark SQL**: Complex HiveQL queries with window functions, CTEs, joins
- **Spark Structured Streaming**: Stateful aggregations, watermarking, exactly-once semantics

### Performance Optimization (Citi requirement)
- Broadcast joins for small dimension tables
- Strategic caching with `cache()` / `persist(MEMORY_AND_DISK)`
- Partition pruning via partitioned writes (date, region)
- Shuffle optimization via `spark.sql.shuffle.partitions` tuning
- Predicate pushdown on Parquet
- File format trade-offs (Parquet vs ORC) with examples of both

### Data Engineering Practices
- Idempotent ETL jobs (safe to re-run)
- Schema enforcement and data quality checks
- Watermarking for late-arriving data in streaming
- Airflow DAG with task dependencies and retries
- Unit tests with pytest + Spark fixtures
- CI/CD-ready structure

---

## Quick Start

> **Running on Windows?** See [`RUN_ON_WINDOWS.md`](RUN_ON_WINDOWS.md) for a complete CMD walkthrough with `.bat` helper scripts.

> **Note on Docker images**: This project uses `bitnamilegacy/spark:3.5.0`. Bitnami's free Docker Hub catalog was deprecated in September 2025 and old tags now live under the `bitnamilegacy/` namespace. The image bits are identical to the original `bitnami/spark:3.5.0`, just relocated.

### Prerequisites
- Docker Desktop installed and running
- 8GB+ RAM available to Docker
- Ports 8080, 8081, 9092, 4040, 8088 free

### 1. Build and Launch
```
docker compose up -d --build
```

Wait ~60 seconds for Kafka, Spark master, and worker to come up. Verify:
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- Airflow UI: http://localhost:8088 (user: `admin`, pass: `admin`)

### 2. Generate Synthetic Data
```bash
docker compose exec spark-master python /opt/spark-apps/src/etl/data_generator.py --rows 100000
```

This creates 100K synthetic transactions in `data/raw/transactions.csv` and seeds reference data (`customers.csv`, `merchants.csv`).

### 3. Run Batch ETL
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/src/etl/batch_etl.py
```

Output written to `data/processed/transactions_curated/` partitioned by `txn_date` and `region` in Parquet format.

### 4. Run Spark SQL Analytics
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/src/analytics/spark_sql_analytics.py
```

Runs 7 production-grade HiveQL queries covering window functions, anti-joins, rolling aggregates, and customer lifetime value.

### 5. Run Streaming Pipeline
In one terminal, start the streaming job:
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark-apps/src/streaming/streaming_processor.py
```

In another terminal, publish events to Kafka:
```bash
docker compose exec spark-master python /opt/spark-apps/src/streaming/kafka_producer.py
```

The streaming job will write fraud alerts to `data/processed/fraud_alerts/` and rolling stats to console.

### 6. Run via Airflow (optional)
Open http://localhost:8088, enable the `financial_pipeline_daily` DAG, and trigger it manually. It chains data generation → batch ETL → analytics in order.

---

## Project Structure

```
spark-financial-pipeline/
├── docker-compose.yml          # Spark + Kafka + Airflow stack
├── Dockerfile                  # Custom Spark image with Python deps
├── requirements.txt
├── src/
│   ├── etl/
│   │   ├── batch_etl.py        # PySpark batch ETL: raw → curated
│   │   └── data_generator.py   # Synthetic transaction generator
│   ├── analytics/
│   │   └── spark_sql_analytics.py  # HiveQL queries + window functions
│   ├── streaming/
│   │   ├── streaming_processor.py  # Structured Streaming + Kafka
│   │   └── kafka_producer.py       # Test event producer
│   └── utils/
│       ├── spark_session.py    # Configured SparkSession factory
│       └── schemas.py          # Strict schemas for all datasets
├── sql/
│   ├── create_tables.sql       # Hive DDL (Parquet + ORC tables)
│   └── analytics_queries.sql   # Reference HiveQL queries
├── airflow/
│   └── dags/
│       └── financial_pipeline_dag.py
├── tests/
│   └── test_etl.py             # pytest + pyspark unit tests
├── scripts/
│   ├── run_batch.sh
│   ├── run_streaming.sh
│   └── run_all.sh
└── config/
    └── spark-defaults.conf
```

---

## Performance Notes

The batch ETL job demonstrates several optimizations called out in the role description:

1. **Broadcast join** for the customers dimension (~10K rows) against the transactions fact table (100K+ rows)
2. **Partitioned writes** by `(txn_date, region)` for partition pruning on downstream queries
3. **Parquet with Snappy compression** as the default columnar format
4. **Shuffle partition tuning** — set to 8 for this dataset (default 200 is wasteful at this scale)
5. **`MEMORY_AND_DISK` persistence** on the enriched DataFrame reused across multiple aggregations
6. **Predicate pushdown** validated via `df.explain()` output

The streaming job demonstrates:
1. **Watermarking** (`withWatermark`) to bound state for late-arriving events
2. **Stateful aggregations** with `groupBy + window` for time-windowed fraud rules
3. **Exactly-once semantics** via Kafka offsets + idempotent sinks
4. **Trigger intervals** to control micro-batch cadence

---

## Testing

```bash
docker compose exec spark-master pytest /opt/spark-apps/tests/ -v
```

Tests use a local `SparkSession` fixture and validate ETL transformations against expected DataFrames.

---

## Skills Demonstrated (mapped to JD requirements)

| Requirement | How It's Demonstrated |
|------------|----------------------|
| HDFS, fault tolerance | Partitioned Parquet/ORC writes; Spark's lineage-based recovery |
| YARN / resource mgmt | Spark standalone cluster with worker memory/core configs |
| Spark Core | RDD operations in `batch_etl.py` for low-level enrichment |
| Spark SQL | 7 HiveQL queries in `spark_sql_analytics.py` |
| Spark Streaming | Structured Streaming with windows + watermarks |
| PySpark performance | Broadcast joins, caching, partition pruning, shuffle tuning |
| HiveQL + metastore | Hive-style DDL + Spark catalog tables |
| ORC + Parquet | Both formats used; tradeoff documented |
| Kafka | Source + sink in streaming job |
| Airflow | DAG with retries and task deps |
| Python (Pandas/NumPy) | Used in data generation + tests |

---

## License
MIT

# Resume Bullets — Real-Time Financial Transaction Analytics Platform

Drop these under the **Projects** section of the resume. Pick the variant that
fits the space; they're ordered most-impactful → supporting.

---

## Long version (4 bullets)

**Real-Time Financial Transaction Analytics Platform** — PySpark, Spark SQL, Spark Streaming, Kafka, Hive, Airflow, Docker — [GitHub](#)

- Architected an end-to-end big data pipeline processing 100K+ synthetic financial transactions through partitioned Parquet/ORC tables in a Hive metastore, with broadcast joins, strategic caching, and shuffle tuning cutting batch ETL runtime through targeted PySpark optimizations
- Built a Spark Structured Streaming consumer over Kafka with watermarking, sliding-window stateful aggregations, and checkpointed exactly-once semantics, applying three real-time fraud rules (high-amount, velocity, cross-border) and writing partitioned alerts to a Parquet sink
- Authored 7 production-grade Spark SQL / HiveQL analytics queries — window functions (RANK, LAG, rolling moving averages), CTEs, anti-joins, GROUPING SETS, and HyperLogLog percentiles — over Hive catalog tables registered by the ETL job
- Containerized the full stack (Spark master + worker, Kafka + Zookeeper, Airflow) with Docker Compose, orchestrated daily runs with an Airflow DAG, and added pytest unit tests over pure-function ETL transformations

---

## Short version (3 bullets, for tight space)

**Real-Time Financial Transaction Analytics Platform** — PySpark, Spark SQL/Streaming, Kafka, Hive, Airflow — [GitHub](#)

- Built an end-to-end Hadoop-ecosystem pipeline in PySpark: partitioned Parquet/ORC tables, Hive metastore catalog, broadcast joins, caching, and shuffle tuning to optimize batch ETL over 100K+ transactions
- Shipped a Spark Structured Streaming fraud-detection consumer over Kafka with watermarking, sliding-window aggregations, and exactly-once checkpointed sinks; wrote 7 HiveQL analytics queries with window functions and CTEs against the curated Hive tables
- Containerized the full stack (Spark, Kafka, Airflow) with Docker Compose, orchestrated daily ETL with an Airflow DAG, and tested with pytest

---

## Skills section additions

Append to the **Cloud & Distributed Systems** line:
- `Apache Spark (PySpark, Spark SQL, Structured Streaming, Spark Core)`
- `Hadoop ecosystem (HDFS-style partitioned storage, Hive metastore, ORC/Parquet)`
- `Apache Kafka, Apache Airflow`

Append to **Databases & Data** line:
- `HiveQL, partitioned columnar formats (Parquet, ORC)`

---

## Interview talking points

If asked to walk through the project:

1. **Why the project**: "I wanted to demonstrate the full Hadoop/Spark ecosystem in a way that mirrors how a financial services platform actually processes transactions — batch ETL for analytics, streaming for real-time fraud detection, Hive metastore for catalog-backed queries."

2. **Hardest design call**: "Whether to use Hive directly or Spark's catalog API to register tables. I went with Spark's catalog backed by a Derby Hive metastore — gives me the same `SELECT FROM finance.table_name` ergonomics in downstream jobs without standing up a separate Hive server."

3. **What I'd do differently in prod**:
   - Replace embedded Derby with a real metastore (MySQL or Postgres-backed Hive)
   - Move from Spark standalone to YARN or Kubernetes for resource management
   - Add Iceberg or Delta Lake on top of Parquet for ACID + time travel
   - Wire up a real schema registry (Confluent) for Kafka payloads

4. **Performance optimizations I made**:
   - Broadcast joins on customer + merchant dimensions (small tables, ~5K and ~1K rows)
   - `MEMORY_AND_DISK` persistence on the enriched DataFrame (reused for DQ checks + two writes)
   - Partitioned writes by `(txn_date, region)` for query pruning
   - Reduced shuffle partitions from 200 → 8 (dataset size doesn't justify the default)
   - Adaptive Query Execution enabled for runtime partition coalescing and skew join handling
   - Strict schemas on read to avoid the cost of inference and silent type coercion

5. **Why both Parquet and ORC**: "Parquet is the default in the Spark/Databricks world; ORC has slightly better compression and predicate pushdown for some Hive workloads. Real shops often standardize on one, but I wanted to show the trade-off."

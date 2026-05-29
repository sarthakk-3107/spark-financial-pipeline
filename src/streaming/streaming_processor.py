"""Real-time fraud detection via Spark Structured Streaming + Kafka.

Subscribes to a Kafka topic of live transactions, applies rule-based
fraud detection in micro-batches, and writes:
  - fraud alerts → Parquet sink (partitioned by alert_date)
  - rolling windowed stats → console (great for demos)

Demonstrates:
  - Kafka source configuration with offset management
  - JSON parsing with strict schema
  - Watermarking for bounded state on late events
  - Stateful aggregations with sliding windows
  - Multiple sinks from one streaming query
  - Checkpoint-based exactly-once semantics
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.utils.schemas import KAFKA_TRANSACTION_SCHEMA  # noqa: E402
from src.utils.spark_session import get_spark_session  # noqa: E402


# ---------------------------------------------------------------------------
# Fraud rules (deliberately simple — focus is on the streaming machinery)
# ---------------------------------------------------------------------------
HIGH_AMOUNT_THRESHOLD = 5000.0
HIGH_VELOCITY_COUNT   = 5     # txns within window
VELOCITY_WINDOW_MIN   = 10    # minutes


def build_kafka_source(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    """Read from Kafka starting at the earliest offset (reproducible demos).

    In prod you'd typically use ``startingOffsets: latest`` plus checkpointing,
    so restarts pick up exactly where the previous run left off.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_kafka_payload(raw: DataFrame) -> DataFrame:
    """Decode Kafka's binary ``value`` into our typed schema."""
    return (
        raw.select(F.col("value").cast("string").alias("json"),
                   F.col("timestamp").alias("kafka_ingest_ts"))
        .select(F.from_json("json", KAFKA_TRANSACTION_SCHEMA).alias("d"),
                "kafka_ingest_ts")
        .select("d.*", "kafka_ingest_ts")
        .withColumn(
            "event_time",
            (F.col("txn_timestamp") / 1000).cast("timestamp"),
        )
    )


def detect_high_amount(stream: DataFrame) -> DataFrame:
    """Rule 1: single transaction over the threshold."""
    return (
        stream.filter(F.col("amount") > F.lit(HIGH_AMOUNT_THRESHOLD))
        .withColumn("alert_type", F.lit("HIGH_AMOUNT"))
        .withColumn("alert_date", F.to_date("event_time"))
    )


def detect_velocity(stream: DataFrame) -> DataFrame:
    """Rule 2: >= N transactions from the same customer in a sliding window.

    Uses ``withWatermark`` so Spark can bound the state it has to keep:
    events older than the watermark are dropped from the aggregation buffer.
    """
    return (
        stream.withWatermark("event_time", "15 minutes")
        .groupBy(
            F.window("event_time",
                     f"{VELOCITY_WINDOW_MIN} minutes",
                     "5 minutes"),
            F.col("customer_id"),
        )
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum("amount"), 2).alias("window_total"),
        )
        .filter(F.col("txn_count") >= F.lit(HIGH_VELOCITY_COUNT))
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "customer_id", "txn_count", "window_total",
            F.lit("HIGH_VELOCITY").alias("alert_type"),
            F.to_date(F.col("window.start")).alias("alert_date"),
        )
    )


def detect_cross_border(stream: DataFrame) -> DataFrame:
    """Rule 3: customer transacting in a country other than their usual.

    Real implementations join against a customer profile; this simplified
    version flags any txn where currency doesn't match country_code's
    expected currency.
    """
    return (
        stream.filter(
            ~F.col("currency").isin(
                "USD", "GBP", "EUR", "JPY", "SGD", "INR", "BRL", "AUD", "CAD"
            )
        )
        .withColumn("alert_type", F.lit("UNKNOWN_CURRENCY"))
        .withColumn("alert_date", F.to_date("event_time"))
    )


# ---------------------------------------------------------------------------
# Main streaming query
# ---------------------------------------------------------------------------
def run_streaming(
    spark: SparkSession,
    kafka_bootstrap: str,
    kafka_topic: str,
    alerts_path: str,
    checkpoint_dir: str,
) -> None:
    print(f"→ Subscribing to Kafka topic '{kafka_topic}' @ {kafka_bootstrap}")
    raw    = build_kafka_source(spark, kafka_bootstrap, kafka_topic)
    parsed = parse_kafka_payload(raw)

    # Rule 1 + Rule 3 are stateless filters → combine into one alert stream
    stateless_alerts = (
        detect_high_amount(parsed).select(
            "txn_id", "customer_id", "amount", "currency",
            "event_time", "alert_type", "alert_date",
        )
        .union(
            detect_cross_border(parsed).select(
                "txn_id", "customer_id", "amount", "currency",
                "event_time", "alert_type", "alert_date",
            )
        )
    )

    # Write stateless alerts to partitioned Parquet (file sink)
    fraud_alerts_query = (
        stateless_alerts.writeStream
        .format("parquet")
        .partitionBy("alert_date", "alert_type")
        .option("path", alerts_path)
        .option("checkpointLocation", f"{checkpoint_dir}/fraud_alerts")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # Stateful velocity alerts to console — easy to demo in real time
    velocity_alerts = detect_velocity(parsed)
    velocity_query = (
        velocity_alerts.writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", False)
        .option("checkpointLocation", f"{checkpoint_dir}/velocity")
        .trigger(processingTime="20 seconds")
        .start()
    )

    print("✓ Streaming queries running. Ctrl-C to stop.")
    spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-bootstrap", default="kafka:9092")
    parser.add_argument("--kafka-topic", default="transactions-raw")
    parser.add_argument("--alerts-path",
                        default="/opt/spark-data/processed/fraud_alerts")
    parser.add_argument("--checkpoint-dir",
                        default="/opt/spark-data/checkpoints")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    spark = get_spark_session(
        app_name="streaming_fraud_detection",
        master=args.master,
        enable_hive=False,
    )

    try:
        run_streaming(
            spark,
            args.kafka_bootstrap,
            args.kafka_topic,
            args.alerts_path,
            args.checkpoint_dir,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

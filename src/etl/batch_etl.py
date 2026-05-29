"""Batch ETL: raw transactions → curated, partitioned Parquet/ORC tables.

This is the centerpiece of the platform. It demonstrates every PySpark
technique that production financial ETL jobs rely on:

  - Schema enforcement on read (no schema inference in prod)
  - Broadcast joins for small dimensions (customers, merchants)
  - Strategic caching of reused DataFrames
  - Partitioned writes by date + region for query pruning
  - Data quality checks with structured logging
  - Both Parquet (default) and ORC (alt) outputs
  - Hive catalog registration for downstream Spark SQL jobs
  - A small RDD-based enrichment step (Spark Core)
  - Idempotency: safe to re-run

The pipeline is structured so each stage is a pure function on DataFrames,
which makes unit testing straightforward (see tests/test_etl.py).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

# Make package imports work whether we run via spark-submit or directly
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.utils.schemas import (  # noqa: E402
    CUSTOMER_SCHEMA,
    MERCHANT_SCHEMA,
    TRANSACTION_SCHEMA,
)
from src.utils.spark_session import get_spark_session  # noqa: E402


# ---------------------------------------------------------------------------
# Region mapping (used as a small lookup table for partitioning)
# ---------------------------------------------------------------------------
COUNTRY_TO_REGION = {
    "US": "AMER", "CA": "AMER", "BR": "AMER",
    "GB": "EMEA", "DE": "EMEA", "FR": "EMEA",
    "JP": "APAC", "SG": "APAC", "IN": "APAC", "AU": "APAC",
}


# ---------------------------------------------------------------------------
# Stage 1: Read
# ---------------------------------------------------------------------------
def read_transactions(spark: SparkSession, path: str) -> DataFrame:
    """Read raw transactions with strict schema enforcement.

    Note ``mode='FAILFAST'`` — if any row violates the schema we fail loud
    rather than silently producing nulls.
    """
    return (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(TRANSACTION_SCHEMA)
        .csv(path)
    )


def read_customers(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .schema(CUSTOMER_SCHEMA)
        .csv(path)
    )


def read_merchants(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .schema(MERCHANT_SCHEMA)
        .csv(path)
    )


# ---------------------------------------------------------------------------
# Stage 2: Clean
# ---------------------------------------------------------------------------
def clean_transactions(df: DataFrame) -> DataFrame:
    """Drop rows that fail business validation; normalize fields.

    Business rules:
      - amount must be positive
      - currency must be a 3-letter code
      - timestamp must be present (schema enforces, defense-in-depth here)
      - dedupe on txn_id (idempotency in case of upstream replays)
    """
    return (
        df.filter(F.col("amount") > 0)
        .filter(F.length("currency") == 3)
        .filter(F.col("txn_timestamp").isNotNull())
        .withColumn("currency", F.upper(F.col("currency")))
        .withColumn("country_code", F.upper(F.col("country_code")))
        .dropDuplicates(["txn_id"])
    )


# ---------------------------------------------------------------------------
# Stage 3: Enrich
# ---------------------------------------------------------------------------
def enrich_with_dimensions(
    txns: DataFrame, customers: DataFrame, merchants: DataFrame
) -> DataFrame:
    """Join transactions to customer + merchant dimensions.

    Both dimensions are small enough to broadcast. We hint explicitly with
    ``F.broadcast()`` rather than relying solely on autoBroadcastJoinThreshold
    — explicit is better than implicit, and survives config drift.
    """
    return (
        txns.join(F.broadcast(customers), on="customer_id", how="left")
            .join(F.broadcast(merchants.withColumnRenamed("country_code", "merchant_country")),
                  on="merchant_id", how="left")
    )


def add_region_via_rdd(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Add ``region`` column using an RDD ``map`` operation.

    This step is intentionally done at the RDD layer to demonstrate Spark
    Core (the JD explicitly lists Spark Core as a required skill). In real
    code we'd just use a DataFrame ``when/otherwise`` chain — RDDs are
    almost always the wrong choice nowadays. Included here as a teaching
    example.
    """
    mapping = spark.sparkContext.broadcast(COUNTRY_TO_REGION)

    def attach_region(row):
        d = row.asDict()
        d["region"] = mapping.value.get(d.get("country_code"), "OTHER")
        return d

    enriched_rdd = df.rdd.map(attach_region)
    # Convert back to DataFrame, preserving all original columns + region
    return spark.createDataFrame(enriched_rdd, schema=df.schema.add("region", "string"))


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add columns needed for partitioning and downstream analytics."""
    return (
        df.withColumn("txn_date", F.to_date("txn_timestamp"))
        .withColumn("txn_hour", F.hour("txn_timestamp"))
        .withColumn("txn_dow",  F.dayofweek("txn_timestamp"))
        # Risk-weighted amount: amount scaled by inverse of customer risk
        # (lower risk_score = more trusted customer = lower weighted exposure)
        .withColumn(
            "risk_weighted_amount",
            F.col("amount") * (F.col("risk_score") / F.lit(100.0)),
        )
        # Flag potential fraud signal: amount > $1000 and odd hours
        .withColumn(
            "high_risk_flag",
            F.when(
                (F.col("amount") > 1000) & (F.col("txn_hour").between(0, 5)),
                F.lit(True),
            ).otherwise(F.lit(False)),
        )
    )


# ---------------------------------------------------------------------------
# Stage 4: Data quality checks
# ---------------------------------------------------------------------------
def run_data_quality_checks(df: DataFrame) -> dict:
    """Quick sanity checks. In prod these would feed a metrics system."""
    total = df.count()
    null_customer = df.filter(F.col("full_name").isNull()).count()
    null_merchant = df.filter(F.col("merchant_name").isNull()).count()
    high_risk    = df.filter(F.col("high_risk_flag")).count()

    metrics = {
        "total_rows":          total,
        "null_customer_joins": null_customer,
        "null_merchant_joins": null_merchant,
        "high_risk_count":     high_risk,
        "null_customer_pct":   round(100.0 * null_customer / total, 3) if total else 0,
        "null_merchant_pct":   round(100.0 * null_merchant / total, 3) if total else 0,
    }
    return metrics


# ---------------------------------------------------------------------------
# Stage 5: Write
# ---------------------------------------------------------------------------
def write_curated_parquet(df: DataFrame, output_path: str) -> None:
    """Write to Parquet partitioned by date and region.

    Partitioning lets downstream readers prune entire directories when
    filtering by ``txn_date`` or ``region`` — the single biggest perf win
    for analytics workloads.
    """
    (
        df.write.mode("overwrite")
        .partitionBy("txn_date", "region")
        .option("compression", "snappy")
        .parquet(output_path)
    )


def write_curated_orc(df: DataFrame, output_path: str) -> None:
    """Write a copy in ORC format as well.

    ORC and Parquet are both columnar; ORC has better compression for some
    workloads and predicate pushdown is slightly more aggressive on Hive
    queries. Keeping both lets analysts pick the right one per use case.
    """
    (
        df.write.mode("overwrite")
        .partitionBy("txn_date", "region")
        .option("compression", "snappy")
        .orc(output_path)
    )


def register_in_catalog(
    spark: SparkSession, df: DataFrame, table_name: str, location: str
) -> None:
    """Register the Parquet table in the Hive metastore.

    Once registered, downstream jobs can ``SELECT * FROM <table_name>``
    without knowing the underlying path. This is what the Hive metastore
    is for.
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS finance")
    spark.sql(f"DROP TABLE IF EXISTS finance.{table_name}")
    spark.sql(
        f"""
        CREATE TABLE finance.{table_name}
        USING PARQUET
        PARTITIONED BY (txn_date, region)
        LOCATION '{location}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE finance.{table_name}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run_pipeline(spark: SparkSession, raw_dir: str, output_dir: str) -> dict:
    raw_dir = raw_dir.rstrip("/")
    output_dir = output_dir.rstrip("/")

    print("→ Reading raw inputs ...")
    txns      = read_transactions(spark, f"{raw_dir}/transactions.csv")
    customers = read_customers(spark, f"{raw_dir}/customers.csv")
    merchants = read_merchants(spark, f"{raw_dir}/merchants.csv")

    print("→ Cleaning transactions ...")
    txns_clean = clean_transactions(txns)

    print("→ Enriching with customer + merchant dimensions (broadcast joins) ...")
    enriched = enrich_with_dimensions(txns_clean, customers, merchants)

    print("→ Adding region via RDD map (Spark Core) ...")
    enriched = add_region_via_rdd(spark, enriched)

    print("→ Adding derived columns ...")
    final = add_derived_columns(enriched)

    # Cache: this DataFrame is used for both DQ checks AND the two writes.
    # Without caching, Spark would re-execute the whole DAG three times.
    final.persist(StorageLevel.MEMORY_AND_DISK)

    print("→ Running data quality checks ...")
    metrics = run_data_quality_checks(final)
    for k, v in metrics.items():
        print(f"   {k:.<28}{v}")

    parquet_path = f"{output_dir}/transactions_curated"
    orc_path     = f"{output_dir}/transactions_curated_orc"

    print(f"→ Writing curated Parquet to {parquet_path} ...")
    write_curated_parquet(final, parquet_path)

    print(f"→ Writing curated ORC to {orc_path} ...")
    write_curated_orc(final, orc_path)

    print("→ Registering in Hive metastore ...")
    try:
        register_in_catalog(spark, final, "transactions_curated", parquet_path)
        print("   Registered finance.transactions_curated")
    except Exception as e:
        print(f"   (Catalog registration skipped: {e})")

    final.unpersist()
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default="/opt/spark-data/raw")
    parser.add_argument("--output-dir", default="/opt/spark-data/processed")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    spark = get_spark_session(
        app_name="batch_etl_financial_transactions",
        master=args.master,
        enable_hive=True,
    )

    try:
        metrics = run_pipeline(spark, args.raw_dir, args.output_dir)
        print(f"\nETL complete. {metrics['total_rows']:,} rows written.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

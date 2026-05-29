"""Spark SQL analytics over curated transaction data.

Demonstrates production HiveQL patterns:
  - Window functions (RANK, LAG, ROLLING SUM, percentiles)
  - CTEs and subqueries
  - Anti-joins for finding missing data
  - GROUPING SETS / ROLLUP for multi-dim aggregation
  - APPROX_COUNT_DISTINCT for fast cardinality estimates

All queries run against the Hive catalog table registered by batch_etl.py,
so we exercise the metastore round-trip rather than just ad-hoc DataFrame ops.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.utils.spark_session import get_spark_session  # noqa: E402


# ---------------------------------------------------------------------------
# Each query is named, documented, and isolated for clarity.
# ---------------------------------------------------------------------------

QUERY_TOP_MERCHANTS = """
-- Q1: Top 10 merchants by total transaction volume, with rank
SELECT
    merchant_id,
    merchant_name,
    category,
    COUNT(*)            AS txn_count,
    ROUND(SUM(amount), 2) AS total_volume,
    ROUND(AVG(amount), 2) AS avg_ticket,
    RANK() OVER (ORDER BY SUM(amount) DESC) AS volume_rank
FROM   transactions_curated
GROUP BY merchant_id, merchant_name, category
ORDER BY volume_rank
LIMIT 10
"""


QUERY_CUSTOMER_VELOCITY = """
-- Q2: Customer spend velocity using LAG to find inter-transaction times.
-- Highlights customers whose 7-day spend exceeds 3x their 30-day average,
-- a classic fraud-detection feature.
WITH txn_with_lag AS (
    SELECT
        customer_id,
        txn_timestamp,
        amount,
        LAG(txn_timestamp) OVER (PARTITION BY customer_id ORDER BY txn_timestamp) AS prev_ts,
        SUM(amount) OVER (
            PARTITION BY customer_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL 7  DAYS PRECEDING AND CURRENT ROW
        ) AS spend_7d,
        SUM(amount) OVER (
            PARTITION BY customer_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL 30 DAYS PRECEDING AND CURRENT ROW
        ) AS spend_30d
    FROM transactions_curated
)
SELECT
    customer_id,
    txn_timestamp,
    ROUND(spend_7d, 2)  AS spend_7d,
    ROUND(spend_30d, 2) AS spend_30d,
    ROUND(spend_7d / NULLIF(spend_30d / 30.0 * 7.0, 0), 2) AS velocity_ratio
FROM   txn_with_lag
WHERE  spend_30d > 0
  AND  spend_7d > 3 * (spend_30d / 30.0 * 7.0)
ORDER BY velocity_ratio DESC
LIMIT 20
"""


QUERY_DAILY_REVENUE_BY_REGION = """
-- Q3: Daily revenue per region with running 7-day moving average.
SELECT
    txn_date,
    region,
    ROUND(SUM(amount), 2) AS daily_volume,
    ROUND(
        AVG(SUM(amount)) OVER (
            PARTITION BY region
            ORDER BY txn_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS volume_7d_ma
FROM   transactions_curated
GROUP BY txn_date, region
ORDER BY txn_date, region
"""


QUERY_CHANNEL_MIX = """
-- Q4: Channel mix per region using GROUPING SETS for multi-level aggregation.
-- Returns per-channel-region totals AND region totals AND grand total in one pass.
SELECT
    COALESCE(region,  'ALL_REGIONS')  AS region,
    COALESCE(channel, 'ALL_CHANNELS') AS channel,
    COUNT(*)              AS txn_count,
    ROUND(SUM(amount), 2) AS total_volume
FROM   transactions_curated
GROUP BY GROUPING SETS ((region, channel), (region), ())
ORDER BY region, channel
"""


QUERY_HIGH_RISK_PATTERNS = """
-- Q5: High-risk transaction patterns: large amounts at odd hours
-- on accounts with above-median risk scores.
WITH risk_threshold AS (
    SELECT percentile_approx(risk_score, 0.5) AS median_risk
    FROM   transactions_curated
)
SELECT
    t.customer_id,
    t.full_name,
    t.risk_score,
    t.txn_id,
    t.amount,
    t.txn_hour,
    t.country_code,
    t.merchant_name,
    t.category
FROM   transactions_curated t
CROSS  JOIN risk_threshold r
WHERE  t.amount > 1000
  AND  t.txn_hour BETWEEN 0 AND 5
  AND  t.risk_score > r.median_risk
ORDER BY t.amount DESC
LIMIT 50
"""


QUERY_DORMANT_CUSTOMERS = """
-- Q6: Customers with no transactions in the last 30 days (anti-join).
-- Useful for retention campaigns.
SELECT DISTINCT
    c.customer_id,
    c.full_name,
    c.customer_segment
FROM   transactions_curated c
WHERE  NOT EXISTS (
    SELECT 1
    FROM   transactions_curated t
    WHERE  t.customer_id = c.customer_id
      AND  t.txn_date >= date_sub(current_date(), 30)
)
LIMIT 100
"""


QUERY_CARDINALITY_PROFILE = """
-- Q7: Dataset profile with APPROX_COUNT_DISTINCT (HyperLogLog) for speed.
-- Useful for data validation dashboards.
SELECT
    COUNT(*)                                              AS total_txns,
    APPROX_COUNT_DISTINCT(customer_id)                    AS approx_unique_customers,
    APPROX_COUNT_DISTINCT(merchant_id)                    AS approx_unique_merchants,
    APPROX_COUNT_DISTINCT(device_id)                      AS approx_unique_devices,
    COUNT(DISTINCT country_code)                          AS unique_countries,
    ROUND(MIN(amount), 2)                                 AS min_amount,
    ROUND(MAX(amount), 2)                                 AS max_amount,
    ROUND(AVG(amount), 2)                                 AS avg_amount,
    ROUND(percentile_approx(amount, 0.95), 2)             AS p95_amount,
    ROUND(percentile_approx(amount, 0.99), 2)             AS p99_amount
FROM transactions_curated
"""


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
QUERIES = [
    ("Top 10 merchants by volume",            QUERY_TOP_MERCHANTS),
    ("Customer spend velocity (fraud signal)", QUERY_CUSTOMER_VELOCITY),
    ("Daily revenue by region (7d MA)",        QUERY_DAILY_REVENUE_BY_REGION),
    ("Channel mix (GROUPING SETS)",            QUERY_CHANNEL_MIX),
    ("High-risk patterns",                     QUERY_HIGH_RISK_PATTERNS),
    ("Dormant customers (anti-join)",          QUERY_DORMANT_CUSTOMERS),
    ("Dataset cardinality profile",            QUERY_CARDINALITY_PROFILE),
]


def show_query(spark: SparkSession, title: str, sql: str, n: int = 20) -> DataFrame:
    print("\n" + "=" * 80)
    print(f"  {title}")
    print("=" * 80)
    df = spark.sql(sql)
    df.show(n, truncate=False)
    return df


def maybe_register_from_parquet(spark, parquet_path):
    """Load partitioned parquet as a temp view all queries can read."""
    df = spark.read.parquet(parquet_path)
    df.createOrReplaceTempView("transactions_curated")
    print(f"-> Loaded {df.count():,} rows from {parquet_path}")

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--parquet-path",
                        default="/opt/spark-data/processed/transactions_curated")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    spark = get_spark_session(
        app_name="spark_sql_analytics",
        master=args.master,
        enable_hive=True,
    )

    try:
        maybe_register_from_parquet(spark, args.parquet_path)
        for title, sql in QUERIES:
            show_query(spark, title, sql)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

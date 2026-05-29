-- ============================================================================
-- Reference HiveQL queries.
--
-- These mirror the queries in src/analytics/spark_sql_analytics.py but in a
-- plain-SQL form that can be pasted into beeline, Hue, or any Hive-compatible
-- client. They're ordered roughly from beginner → advanced.
-- ============================================================================

USE finance;

-- ---------------------------------------------------------------------------
-- Basics
-- ---------------------------------------------------------------------------
SELECT COUNT(*) AS total_rows FROM transactions_curated;

SELECT channel, COUNT(*) AS n, ROUND(SUM(amount), 2) AS total
FROM   transactions_curated
GROUP  BY channel
ORDER  BY total DESC;


-- ---------------------------------------------------------------------------
-- Window function: rank merchants per region by volume
-- ---------------------------------------------------------------------------
SELECT *
FROM (
    SELECT
        region,
        merchant_id,
        merchant_name,
        SUM(amount) AS volume,
        RANK() OVER (PARTITION BY region ORDER BY SUM(amount) DESC) AS rk
    FROM   transactions_curated
    GROUP  BY region, merchant_id, merchant_name
) t
WHERE rk <= 5;


-- ---------------------------------------------------------------------------
-- Self-join with LAG: find customers' inter-transaction times
-- ---------------------------------------------------------------------------
WITH inter AS (
    SELECT
        customer_id,
        txn_timestamp,
        LAG(txn_timestamp) OVER (PARTITION BY customer_id ORDER BY txn_timestamp) AS prev_ts
    FROM transactions_curated
)
SELECT customer_id,
       AVG(unix_timestamp(txn_timestamp) - unix_timestamp(prev_ts)) AS avg_gap_seconds
FROM   inter
WHERE  prev_ts IS NOT NULL
GROUP  BY customer_id
ORDER  BY avg_gap_seconds DESC
LIMIT 20;


-- ---------------------------------------------------------------------------
-- Cohort analysis: monthly active customers
-- ---------------------------------------------------------------------------
SELECT
    date_format(txn_date, 'yyyy-MM') AS month,
    COUNT(DISTINCT customer_id)      AS mau,
    ROUND(SUM(amount), 2)            AS volume
FROM transactions_curated
GROUP BY date_format(txn_date, 'yyyy-MM')
ORDER BY month;


-- ---------------------------------------------------------------------------
-- Percentile with grouping: customer-level spend distribution
-- ---------------------------------------------------------------------------
WITH per_customer AS (
    SELECT customer_id, SUM(amount) AS lifetime_spend
    FROM   transactions_curated
    GROUP  BY customer_id
)
SELECT
    percentile_approx(lifetime_spend, 0.50) AS p50,
    percentile_approx(lifetime_spend, 0.90) AS p90,
    percentile_approx(lifetime_spend, 0.99) AS p99,
    MAX(lifetime_spend)                     AS max_spend
FROM per_customer;

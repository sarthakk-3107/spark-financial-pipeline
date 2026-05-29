-- ============================================================================
-- Hive DDL for the Financial Transaction Analytics Platform
--
-- Reference DDL showing how the same data model would be expressed in pure
-- Hive (rather than via Spark's catalog API as batch_etl.py does).
-- ============================================================================

CREATE DATABASE IF NOT EXISTS finance
COMMENT 'Curated financial transaction analytics'
LOCATION '/opt/spark-data/warehouse/finance.db';

USE finance;

-- ---------------------------------------------------------------------------
-- Fact table: curated transactions, partitioned, columnar.
-- ---------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS transactions_curated (
    txn_id               STRING,
    customer_id          STRING,
    merchant_id          STRING,
    amount               DOUBLE,
    currency             STRING,
    txn_timestamp        TIMESTAMP,
    txn_type             STRING,
    channel              STRING,
    country_code         STRING,
    device_id            STRING,
    ip_address           STRING,
    is_chargeback        BOOLEAN,
    full_name            STRING,
    email                STRING,
    signup_date          STRING,
    risk_score           INT,
    customer_segment     STRING,
    home_country         STRING,
    merchant_name        STRING,
    mcc_code             STRING,
    category             STRING,
    registered_date      STRING,
    trust_score          INT,
    merchant_country     STRING,
    txn_hour             INT,
    txn_dow              INT,
    risk_weighted_amount DOUBLE,
    high_risk_flag       BOOLEAN
)
PARTITIONED BY (txn_date DATE, region STRING)
STORED AS PARQUET
LOCATION '/opt/spark-data/processed/transactions_curated'
TBLPROPERTIES ('parquet.compress'='SNAPPY');

-- Same table, ORC variant for HiveQL workloads that benefit from ORC's
-- predicate pushdown.
CREATE EXTERNAL TABLE IF NOT EXISTS transactions_curated_orc
LIKE transactions_curated;

ALTER TABLE transactions_curated_orc SET FILEFORMAT ORC;
ALTER TABLE transactions_curated_orc SET LOCATION
    '/opt/spark-data/processed/transactions_curated_orc';

-- Discover all partitions written by the ETL job
MSCK REPAIR TABLE transactions_curated;
MSCK REPAIR TABLE transactions_curated_orc;

-- Compute statistics so the optimizer can make smarter join decisions
ANALYZE TABLE transactions_curated COMPUTE STATISTICS;
ANALYZE TABLE transactions_curated COMPUTE STATISTICS FOR COLUMNS
    customer_id, merchant_id, amount, channel, country_code;

-- ---------------------------------------------------------------------------
-- Materialized aggregations (write-once, read-many)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS daily_revenue_by_region (
    txn_date     DATE,
    region       STRING,
    txn_count    BIGINT,
    total_volume DOUBLE,
    avg_ticket   DOUBLE
)
STORED AS PARQUET
LOCATION '/opt/spark-data/processed/agg_daily_revenue';

CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id     STRING,
    txn_id       STRING,
    customer_id  STRING,
    amount       DOUBLE,
    currency     STRING,
    event_time   TIMESTAMP,
    alert_type   STRING
)
PARTITIONED BY (alert_date DATE)
STORED AS PARQUET
LOCATION '/opt/spark-data/processed/fraud_alerts';

"""Airflow DAG for the daily financial transaction pipeline.

Chains: generate data → batch ETL → analytics.

The streaming pipeline runs continuously and isn't part of this DAG —
it would be managed by a separate service supervisor in production.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# ---------------------------------------------------------------------------
# Spark-submit boilerplate
# ---------------------------------------------------------------------------
SPARK_HOME    = "/opt/bitnami/spark"
SPARK_MASTER  = "spark://spark-master:7077"
APPS_DIR      = "/opt/spark-apps"

SPARK_SUBMIT = (
    f"docker exec spark-master {SPARK_HOME}/bin/spark-submit "
    f"--master {SPARK_MASTER} "
    f"--conf spark.sql.shuffle.partitions=8 "
)

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="financial_pipeline_daily",
    description="Daily financial transactions ETL + analytics",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",   # 2am daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["spark", "finance", "etl"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_synthetic_data",
        bash_command=(
            "docker exec spark-master python "
            f"{APPS_DIR}/src/etl/data_generator.py --rows 100000"
        ),
    )

    batch_etl = BashOperator(
        task_id="batch_etl",
        bash_command=f"{SPARK_SUBMIT} {APPS_DIR}/src/etl/batch_etl.py",
    )

    sql_analytics = BashOperator(
        task_id="spark_sql_analytics",
        bash_command=f"{SPARK_SUBMIT} {APPS_DIR}/src/analytics/spark_sql_analytics.py",
    )

    data_quality = BashOperator(
        task_id="data_quality_summary",
        bash_command=(
            "echo 'DQ check placeholder — in prod this would query "
            "the catalog and fail the DAG on threshold violations'"
        ),
    )

    # Dependency graph: linear, with DQ as the last gate.
    generate_data >> batch_etl >> sql_analytics >> data_quality

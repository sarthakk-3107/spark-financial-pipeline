"""Unit tests for ETL transformation functions.

Uses a local SparkSession fixture so tests run on any laptop without a cluster.
The pure-function style of batch_etl.py makes this straightforward: each
transformation takes a DataFrame in and returns a DataFrame out.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.etl.batch_etl import (  # noqa: E402
    add_derived_columns,
    add_region_via_rdd,
    clean_transactions,
    enrich_with_dimensions,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def spark() -> SparkSession:
    s = (
        SparkSession.builder
        .appName("etl-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def raw_txns(spark):
    rows = [
        # Valid rows
        ("T1", "C1", "M1", 100.0, "USD",
         datetime(2025, 5, 1, 12), "debit",  "online", "US", "D1", "1.1.1.1", False),
        ("T2", "C2", "M2", 250.5, "EUR",
         datetime(2025, 5, 1, 14), "credit", "pos",    "DE", "D2", "1.1.1.2", False),
        # Should be filtered: non-positive amount
        ("T3", "C3", "M3", -10.0, "USD",
         datetime(2025, 5, 1, 15), "debit",  "online", "US", "D3", "1.1.1.3", False),
        # Should be filtered: bad currency length
        ("T4", "C4", "M4", 50.0, "USDX",
         datetime(2025, 5, 1, 16), "debit",  "online", "US", "D4", "1.1.1.4", False),
        # Duplicate of T1 — should be deduped
        ("T1", "C1", "M1", 100.0, "USD",
         datetime(2025, 5, 1, 12), "debit",  "online", "US", "D1", "1.1.1.1", False),
        # Big amount at 3am → should trip high_risk_flag downstream
        ("T5", "C1", "M1", 2500.0, "USD",
         datetime(2025, 5, 1, 3), "debit", "online", "US", "D5", "1.1.1.5", False),
    ]
    cols = ["txn_id", "customer_id", "merchant_id", "amount", "currency",
            "txn_timestamp", "txn_type", "channel", "country_code",
            "device_id", "ip_address", "is_chargeback"]
    return spark.createDataFrame(rows, cols)


@pytest.fixture
def customers(spark):
    rows = [
        ("C1", "Alice", "a@x.com", "2020-01-01", 20, "retail",  "US"),
        ("C2", "Bob",   "b@x.com", "2019-06-15", 40, "premium", "DE"),
    ]
    cols = ["customer_id", "full_name", "email", "signup_date",
            "risk_score", "customer_segment", "home_country"]
    return spark.createDataFrame(rows, cols)


@pytest.fixture
def merchants(spark):
    rows = [
        ("M1", "Acme Inc",    "5411", "grocery",    "2015-03-01", 80, "US"),
        ("M2", "EuroMart",    "5812", "restaurants","2017-09-12", 70, "DE"),
    ]
    cols = ["merchant_id", "merchant_name", "mcc_code", "category",
            "registered_date", "trust_score", "country_code"]
    return spark.createDataFrame(rows, cols)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
def test_clean_drops_invalid_rows(raw_txns):
    cleaned = clean_transactions(raw_txns)
    txn_ids = {r["txn_id"] for r in cleaned.collect()}
    # T3 (negative), T4 (bad currency), and dup T1 should all be gone
    assert txn_ids == {"T1", "T2", "T5"}


def test_clean_upper_cases_currency(raw_txns, spark):
    df = spark.createDataFrame(
        [("X", "C", "M", 50.0, "usd", datetime(2025, 5, 1), "debit",
          "online", "us", "D", "1.1.1.1", False)],
        raw_txns.columns,
    )
    cleaned = clean_transactions(df).collect()
    assert cleaned[0]["currency"] == "USD"
    assert cleaned[0]["country_code"] == "US"


def test_enrich_left_joins_dimensions(raw_txns, customers, merchants):
    cleaned  = clean_transactions(raw_txns)
    enriched = enrich_with_dimensions(cleaned, customers, merchants)
    cols = enriched.columns
    assert "full_name" in cols
    assert "merchant_name" in cols
    # No rows lost on left join
    assert enriched.count() == cleaned.count()


def test_region_mapping(spark, raw_txns, customers, merchants):
    cleaned  = clean_transactions(raw_txns)
    enriched = enrich_with_dimensions(cleaned, customers, merchants)
    with_region = add_region_via_rdd(spark, enriched)
    regions = {r["region"] for r in with_region.collect()}
    # US → AMER, DE → EMEA
    assert "AMER" in regions and "EMEA" in regions


def test_high_risk_flag(spark, raw_txns, customers, merchants):
    cleaned  = clean_transactions(raw_txns)
    enriched = enrich_with_dimensions(cleaned, customers, merchants)
    enriched = add_region_via_rdd(spark, enriched)
    derived  = add_derived_columns(enriched)

    flagged = derived.filter(F.col("high_risk_flag")).collect()
    flagged_ids = {r["txn_id"] for r in flagged}
    # T5: amount 2500 at 3am → flagged. T1/T2: not flagged.
    assert "T5" in flagged_ids
    assert "T1" not in flagged_ids


def test_risk_weighted_amount(spark, raw_txns, customers, merchants):
    cleaned  = clean_transactions(raw_txns)
    enriched = enrich_with_dimensions(cleaned, customers, merchants)
    enriched = add_region_via_rdd(spark, enriched)
    derived  = add_derived_columns(enriched)

    # Customer C1 (risk_score 20) txn T1 (amount 100) → 100 * 0.20 = 20.0
    row = derived.filter(F.col("txn_id") == "T1").first()
    assert abs(row["risk_weighted_amount"] - 20.0) < 1e-6

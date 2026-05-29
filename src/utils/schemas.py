"""Explicit schemas for every dataset in the pipeline.

Inferring schemas on read is convenient for prototypes but a footgun in
production: bad data silently corrupts dtypes. We enforce schemas instead.
"""
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    TimestampType,
    IntegerType,
    BooleanType,
)


# Raw transaction events as they land from upstream systems
TRANSACTION_SCHEMA = StructType([
    StructField("txn_id",        StringType(),    False),
    StructField("customer_id",   StringType(),    False),
    StructField("merchant_id",   StringType(),    False),
    StructField("amount",        DoubleType(),    False),
    StructField("currency",      StringType(),    False),
    StructField("txn_timestamp", TimestampType(), False),
    StructField("txn_type",      StringType(),    False),  # debit | credit | transfer
    StructField("channel",       StringType(),    False),  # online | pos | atm | mobile
    StructField("country_code",  StringType(),    False),
    StructField("device_id",     StringType(),    True),
    StructField("ip_address",    StringType(),    True),
    StructField("is_chargeback", BooleanType(),   True),
])


# Customer dimension — small lookup table, ideal for broadcast joins
CUSTOMER_SCHEMA = StructType([
    StructField("customer_id",      StringType(),  False),
    StructField("full_name",        StringType(),  False),
    StructField("email",            StringType(),  True),
    StructField("signup_date",      StringType(),  False),
    StructField("risk_score",       IntegerType(), False),  # 0-100
    StructField("customer_segment", StringType(),  False),  # retail | premium | private
    StructField("home_country",     StringType(),  False),
])


# Merchant dimension — also small, also broadcast-friendly
MERCHANT_SCHEMA = StructType([
    StructField("merchant_id",     StringType(),  False),
    StructField("merchant_name",   StringType(),  False),
    StructField("mcc_code",        StringType(),  False),   # merchant category code
    StructField("category",        StringType(),  False),
    StructField("registered_date", StringType(),  False),
    StructField("trust_score",     IntegerType(), False),   # 0-100
    StructField("country_code",    StringType(),  False),
])


# Streaming Kafka payload — matches what the producer publishes
KAFKA_TRANSACTION_SCHEMA = StructType([
    StructField("txn_id",        StringType(), False),
    StructField("customer_id",   StringType(), False),
    StructField("merchant_id",   StringType(), False),
    StructField("amount",        DoubleType(), False),
    StructField("currency",      StringType(), False),
    StructField("txn_timestamp", LongType(),   False),   # epoch millis
    StructField("channel",       StringType(), False),
    StructField("country_code",  StringType(), False),
])

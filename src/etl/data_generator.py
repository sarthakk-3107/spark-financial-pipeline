"""Synthetic financial transaction generator.

Produces realistic-looking transactions with deliberate patterns
(fraud rings, weekend spikes, currency clusters) so downstream
analytics have signal to find.

Usage:
    python data_generator.py --rows 100000
    python data_generator.py --rows 1000000 --output /tmp/big_data
"""
from __future__ import annotations

import argparse
import os
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)
np.random.seed(42)

# ---------------------------------------------------------------------------
# Reference data
# ---------------------------------------------------------------------------
COUNTRIES = ["US", "GB", "DE", "FR", "JP", "SG", "IN", "BR", "AU", "CA"]
CURRENCIES = {"US": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR",
              "JP": "JPY", "SG": "SGD", "IN": "INR", "BR": "BRL",
              "AU": "AUD", "CA": "CAD"}
CHANNELS = ["online", "pos", "atm", "mobile"]
TXN_TYPES = ["debit", "credit", "transfer"]
SEGMENTS = ["retail", "premium", "private"]
MCC_CATEGORIES = {
    "5411": "grocery",
    "5812": "restaurants",
    "5541": "gas_station",
    "4111": "transportation",
    "5912": "pharmacy",
    "5311": "department_store",
    "5732": "electronics",
    "7011": "lodging",
    "6011": "atm_cash",
    "4900": "utilities",
}


def generate_customers(n: int) -> pd.DataFrame:
    """Generate customer dimension. Small relative to txns (broadcast-join ready)."""
    rows = []
    for i in range(n):
        cust_id = f"CUST{i:06d}"
        rows.append({
            "customer_id":      cust_id,
            "full_name":        fake.name(),
            "email":            fake.email(),
            "signup_date":      fake.date_between("-5y", "today").isoformat(),
            "risk_score":       int(np.clip(np.random.normal(35, 20), 0, 100)),
            "customer_segment": np.random.choice(SEGMENTS, p=[0.7, 0.25, 0.05]),
            "home_country":     np.random.choice(COUNTRIES),
        })
    return pd.DataFrame(rows)


def generate_merchants(n: int) -> pd.DataFrame:
    """Generate merchant dimension."""
    rows = []
    mccs = list(MCC_CATEGORIES.keys())
    for i in range(n):
        mcc = random.choice(mccs)
        rows.append({
            "merchant_id":     f"MERCH{i:05d}",
            "merchant_name":   fake.company(),
            "mcc_code":        mcc,
            "category":        MCC_CATEGORIES[mcc],
            "registered_date": fake.date_between("-10y", "-1y").isoformat(),
            "trust_score":     int(np.clip(np.random.normal(70, 15), 0, 100)),
            "country_code":    np.random.choice(COUNTRIES),
        })
    return pd.DataFrame(rows)


def generate_transactions(
    n: int,
    customers: pd.DataFrame,
    merchants: pd.DataFrame,
    fraud_rate: float = 0.02,
) -> pd.DataFrame:
    """Generate fact table of transactions with realistic patterns."""
    customer_ids = customers["customer_id"].values
    merchant_ids = merchants["merchant_id"].values
    merchant_lookup = merchants.set_index("merchant_id")["country_code"].to_dict()

    start = datetime.now() - timedelta(days=90)
    rows = []

    # Pre-pick a small set of customers + merchants to be "fraud-prone"
    fraud_customers = set(np.random.choice(customer_ids, size=max(5, n // 5000), replace=False))
    fraud_merchants = set(np.random.choice(merchant_ids, size=max(3, n // 10000), replace=False))

    for _ in range(n):
        ts = start + timedelta(seconds=int(np.random.uniform(0, 90 * 86400)))
        cust = np.random.choice(customer_ids)
        merch = np.random.choice(merchant_ids)
        country = merchant_lookup[merch]

        # Most txns are small, a few are large (log-normal mirrors real spend)
        amount = round(float(np.random.lognormal(mean=3.5, sigma=1.2)), 2)

        is_fraud_candidate = cust in fraud_customers or merch in fraud_merchants
        if is_fraud_candidate and random.random() < 0.3:
            # Fraud pattern: large round amount at odd hours
            amount = float(np.random.choice([500, 1000, 2500, 5000, 9999]))
            ts = ts.replace(hour=np.random.choice([2, 3, 4]))

        rows.append({
            "txn_id":        str(uuid.uuid4()),
            "customer_id":   cust,
            "merchant_id":   merch,
            "amount":        amount,
            "currency":      CURRENCIES[country],
            "txn_timestamp": ts.isoformat(),
            "txn_type":      np.random.choice(TXN_TYPES, p=[0.6, 0.3, 0.1]),
            "channel":       np.random.choice(CHANNELS, p=[0.4, 0.3, 0.1, 0.2]),
            "country_code":  country,
            "device_id":     f"DEV{np.random.randint(0, 50000):06d}",
            "ip_address":    fake.ipv4_public(),
            "is_chargeback": random.random() < fraud_rate,
        })
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100_000,
                        help="Number of transaction rows to generate")
    parser.add_argument("--customers", type=int, default=5_000)
    parser.add_argument("--merchants", type=int, default=1_000)
    parser.add_argument("--output", type=str, default="/opt/spark-data/raw",
                        help="Output directory")
    args = parser.parse_args()

    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"→ Generating {args.customers:,} customers ...")
    customers = generate_customers(args.customers)
    customers.to_csv(out_dir / "customers.csv", index=False)

    print(f"→ Generating {args.merchants:,} merchants ...")
    merchants = generate_merchants(args.merchants)
    merchants.to_csv(out_dir / "merchants.csv", index=False)

    print(f"→ Generating {args.rows:,} transactions ...")
    txns = generate_transactions(args.rows, customers, merchants)
    txns.to_csv(out_dir / "transactions.csv", index=False)

    print(f"\nWrote outputs to {out_dir.resolve()}")
    print(f"  customers.csv     {len(customers):>10,} rows")
    print(f"  merchants.csv     {len(merchants):>10,} rows")
    print(f"  transactions.csv  {len(txns):>10,} rows")


if __name__ == "__main__":
    main()

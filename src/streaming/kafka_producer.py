"""Kafka producer for the streaming pipeline.

Continuously publishes synthetic transaction events to the
``transactions-raw`` topic so the streaming consumer has data to chew on.

Run alongside ``streaming_processor.py`` to see the end-to-end pipeline live.
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer

COUNTRIES = ["US", "GB", "DE", "FR", "JP", "SG", "IN", "BR", "AU", "CA"]
CURRENCIES = {"US": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR",
              "JP": "JPY", "SG": "SGD", "IN": "INR", "BR": "BRL",
              "AU": "AUD", "CA": "CAD"}
CHANNELS = ["online", "pos", "atm", "mobile"]


def build_event() -> dict:
    country = random.choice(COUNTRIES)
    # 5% of events are big enough to trip the HIGH_AMOUNT rule
    if random.random() < 0.05:
        amount = round(random.uniform(5000, 20000), 2)
    else:
        amount = round(random.lognormvariate(3.5, 1.0), 2)

    # Concentrate some events on a small set of customers to trip the
    # velocity rule (5 txns / 10 min)
    customer_id = (
        f"CUST{random.randint(0, 9):06d}"
        if random.random() < 0.2
        else f"CUST{random.randint(0, 4999):06d}"
    )

    return {
        "txn_id":        str(uuid.uuid4()),
        "customer_id":   customer_id,
        "merchant_id":   f"MERCH{random.randint(0, 999):05d}",
        "amount":        amount,
        "currency":      CURRENCIES[country],
        "txn_timestamp": int(time.time() * 1000),
        "channel":       random.choice(CHANNELS),
        "country_code":  country,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic",     default="transactions-raw")
    parser.add_argument("--rate",      type=float, default=5.0,
                        help="Events per second")
    parser.add_argument("--duration",  type=int, default=0,
                        help="Stop after N seconds (0 = run forever)")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )

    interval = 1.0 / args.rate
    start    = time.time()
    sent     = 0

    print(f"→ Publishing to {args.topic} @ {args.bootstrap} at {args.rate}/sec")
    try:
        while True:
            event = build_event()
            producer.send(args.topic, key=event["customer_id"], value=event)
            sent += 1
            if sent % 50 == 0:
                producer.flush()
                print(f"   sent {sent} events  (last amount: ${event['amount']:.2f})")
            if args.duration and (time.time() - start) > args.duration:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\nStopped. Total sent: {sent}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()

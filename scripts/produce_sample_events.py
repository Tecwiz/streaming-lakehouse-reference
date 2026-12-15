#!/usr/bin/env python3
"""Produce realistic sample order events to a Kafka topic, using Schema Registry (JSON Schema).

Each order moves through CREATED -> PAID -> SHIPPED, with some cancelled, and a small share of
events sent twice on purpose so the dbt de-duplication has something to do.

Configuration comes from environment variables so no secrets are passed on the command line:
  BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET,
  SCHEMA_REGISTRY_URL, SR_API_KEY, SR_API_SECRET

Example:
  pip install "confluent-kafka[json,schemaregistry]"
  python scripts/produce_sample_events.py --topic orders.events.v1 --orders 500
  python scripts/produce_sample_events.py --dry-run --orders 3     # print events, send nothing
  python scripts/produce_sample_events.py --summary --orders 300   # expected counts, used by verify_snowflake.py
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "order_event.schema.json"
CURRENCIES = ["GBP", "EUR", "USD"]
CHANNELS = ["web", "app", "store", None]


def build_events(order_count: int, duplicate_rate: float, seed: int, start: datetime | None = None) -> list[dict]:
    """Return a list of order events in event-time order, starting from `start` (default: 24 hours ago)."""
    rng = random.Random(seed)
    if start is None:
        start = datetime.now(UTC) - timedelta(days=1)
    events: list[dict] = []
    for _ in range(order_count):
        order_id = f"ORD-{uuid.UUID(int=rng.getrandbits(128)).hex[:10].upper()}"
        customer_n = rng.randint(1, max(1, order_count // 3))
        base = {
            "order_id": order_id,
            "customer_id": f"CUST-{customer_n:05d}",
            "customer_email": f"customer{customer_n:05d}@example.com",
            "currency": rng.choice(CURRENCIES),
            "total_amount": round(rng.uniform(5, 500), 2),
            "item_count": rng.randint(1, 8),
            "channel": rng.choice(CHANNELS),
        }
        t = start + timedelta(seconds=rng.randint(0, 80_000))
        lifecycle = ["CREATED", "PAID", "SHIPPED"]
        if rng.random() < 0.1:
            lifecycle = ["CREATED", "CANCELLED"]
        for event_type in lifecycle:
            t += timedelta(minutes=rng.randint(1, 240))
            events.append(
                {
                    **base,
                    "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
                    "event_type": event_type,
                    "event_time": t.isoformat(timespec="milliseconds"),
                }
            )
    dupes = [dict(e) for e in events if rng.random() < duplicate_rate]
    return sorted(events + dupes, key=lambda e: e["event_time"])


def summarise(events: list[dict]) -> dict:
    """Counts that the Snowflake landing table, staging model and marts should show for these events.

    Event IDs and order IDs depend only on the seed, so the counts are the same on every run with the
    same arguments. Re-running the producer adds the same events again with new event times, so
    landing grows by `total_events` per run while staging and marts stay the same after de-duplication.
    """
    unique = {e["event_id"]: e for e in events}
    latest: dict[str, dict] = {}
    for event in unique.values():
        current = latest.get(event["order_id"])
        if current is None or event["event_time"] > current["event_time"]:
            latest[event["order_id"]] = event
    return {
        "total_events": len(events),
        "unique_events": len(unique),
        "duplicate_events": len(events) - len(unique),
        "orders": len(latest),
        "cancelled_orders": sum(e["event_type"] == "CANCELLED" for e in latest.values()),
        "customers": len({e["customer_id"] for e in unique.values()}),
    }


def produce(topic: str, events: list[dict]) -> None:
    from confluent_kafka import SerializingProducer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.json_schema import JSONSerializer
    from confluent_kafka.serialization import StringSerializer

    def env(name: str) -> str:
        value = os.environ.get(name)
        if not value:
            sys.exit(f"Missing environment variable {name}")
        return value

    sr = SchemaRegistryClient(
        {
            "url": env("SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": f"{env('SR_API_KEY')}:{env('SR_API_SECRET')}",
        }
    )
    producer = SerializingProducer(
        {
            "bootstrap.servers": env("BOOTSTRAP_SERVERS"),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": env("KAFKA_API_KEY"),
            "sasl.password": env("KAFKA_API_SECRET"),
            "enable.idempotence": True,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": JSONSerializer(SCHEMA_PATH.read_text(), sr),
        }
    )

    failures = 0

    def on_delivery(err, _msg):
        nonlocal failures
        if err is not None:
            failures += 1
            print(f"Delivery failed: {err}", file=sys.stderr)

    for event in events:
        # Keyed by order so all events for one order land on the same partition, in order.
        producer.produce(topic=topic, key=event["order_id"], value=event, on_delivery=on_delivery)
        producer.poll(0)
    producer.flush(30)
    print(f"Sent {len(events) - failures} of {len(events)} events to {topic}")
    if failures:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", default="orders.events.v1")
    parser.add_argument("--orders", type=int, default=200, help="number of orders to generate")
    parser.add_argument("--duplicate-rate", type=float, default=0.02, help="share of events sent twice")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true", help="print events instead of sending")
    parser.add_argument("--summary", action="store_true", help="print the expected counts as JSON, send nothing")
    args = parser.parse_args()

    events = build_events(args.orders, args.duplicate_rate, args.seed)
    if args.summary:
        print(json.dumps(summarise(events), indent=2))
        return
    if args.dry_run:
        for event in events:
            print(json.dumps(event))
        print(f"{len(events)} events (dry run, nothing sent)", file=sys.stderr)
        return
    produce(args.topic, events)


if __name__ == "__main__":
    main()

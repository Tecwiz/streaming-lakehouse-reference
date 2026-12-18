#!/usr/bin/env python3
"""Send the sample order events to Azure Event Hubs through its Kafka endpoint, signed in with Entra ID.

The events are the same ones scripts/produce_sample_events.py builds for the AWS path (same seed, same
event IDs, same expected counts), so the verify step can use the same expected numbers.

There is no key or password anywhere: the Kafka client asks the Azure CLI for an Entra ID token
(run `az login` first). The signed-in user needs the "Azure Event Hubs Data Sender" role, which the
Terraform in azure/terraform grants (ADR 0012).

Every event is checked against schemas/order_event.schema.json before anything is sent (ADR 0013), and
the script checks that it can reach the topic before it sends the first event, so a sign-in or role
problem never leaves a half-sent run in the landing table.

Example:
  python azure/scripts/produce_to_event_hubs.py --namespace lhref-a1b2c3-ehns --orders 300
  python azure/scripts/produce_to_event_hubs.py --dry-run --orders 3     # print events, send nothing
  python azure/scripts/produce_to_event_hubs.py --summary --orders 300   # expected counts, as JSON
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "schemas" / "order_event.schema.json"
EVENTHUBS_SUFFIX = "servicebus.windows.net"


def _load_generator():
    path = ROOT / "scripts" / "produce_sample_events.py"
    spec = importlib.util.spec_from_file_location("produce_sample_events", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generator = _load_generator()


def bootstrap_server(namespace: str) -> str:
    """Kafka bootstrap server for an Event Hubs namespace. Accepts a bare name or a full host name."""
    host = namespace.strip().removesuffix(":9093").removesuffix(".")
    if not host.endswith(f".{EVENTHUBS_SUFFIX}"):
        host = f"{host}.{EVENTHUBS_SUFFIX}"
    return f"{host}:9093"


def token_scope(namespace: str) -> str:
    """Entra ID scope for Event Hubs, as documented for Kafka OAuth: https://<namespace host>/.default"""
    host = bootstrap_server(namespace).removesuffix(":9093")
    return f"https://{host}/.default"


def schema_errors(events: list[dict], schema: dict) -> list[str]:
    """Return one message per event that does not match the schema (empty list means all valid)."""
    from jsonschema import Draft7Validator

    validator = Draft7Validator(schema)
    errors = []
    for index, event in enumerate(events):
        for error in validator.iter_errors(event):
            errors.append(f"event {index} ({event.get('event_id', '?')}): {error.message}")
    return errors


def kafka_config(namespace: str, oauth_cb: Callable[[str], tuple[str, float]]) -> dict:
    return {
        "bootstrap.servers": bootstrap_server(namespace),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": oauth_cb,
        "acks": "all",
        # Duplicates from retries are expected and removed in dbt staging, as on the AWS path.
        "enable.idempotence": False,
        "client.id": "streaming-lakehouse-sample-producer",
    }


def azure_cli_oauth_cb(namespace: str) -> Callable[[str], tuple[str, float]]:  # pragma: no cover - needs az login
    from azure.identity import AzureCliCredential

    credential = AzureCliCredential()
    scope = token_scope(namespace)

    def oauth_cb(_config: str) -> tuple[str, float]:
        token = credential.get_token(scope)
        return token.token, float(token.expires_on)

    return oauth_cb


def produce(namespace: str, topic: str, events: list[dict]) -> None:  # pragma: no cover - needs a live namespace
    from confluent_kafka import Producer

    producer = Producer(kafka_config(namespace, azure_cli_oauth_cb(namespace)))
    producer.poll(0)  # runs the token callback before the first request

    # Fail before sending anything if the sign-in, role or topic is wrong.
    try:
        metadata = producer.list_topics(topic=topic, timeout=30)
    except Exception as err:  # noqa: BLE001 - report any client error plainly
        sys.exit(f"Could not reach {topic} on {namespace}: {err}")
    topic_metadata = metadata.topics.get(topic)
    if topic_metadata is None or topic_metadata.error is not None:
        sys.exit(f"Topic {topic} is not available: {getattr(topic_metadata, 'error', 'not found')}")

    failures = 0

    def on_delivery(err, _msg):
        nonlocal failures
        if err is not None:
            failures += 1
            print(f"Delivery failed: {err}", file=sys.stderr)

    started = time.monotonic()
    for event in events:
        # Keyed by order so all events for one order land on the same partition, in order.
        producer.produce(topic, key=event["order_id"], value=json.dumps(event).encode(), on_delivery=on_delivery)
        producer.poll(0)
    remaining = producer.flush(60)
    failures += remaining
    print(f"Sent {len(events) - failures} of {len(events)} events to {topic} in {time.monotonic() - started:.1f}s")
    if failures:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--namespace", default=os.environ.get("EVENTHUBS_NAMESPACE"), help="Event Hubs namespace")
    parser.add_argument("--topic", default="orders.events.v1")
    parser.add_argument("--orders", type=int, default=200, help="number of orders to generate")
    parser.add_argument("--duplicate-rate", type=float, default=0.02, help="share of events sent twice")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true", help="validate and print events, send nothing")
    parser.add_argument("--summary", action="store_true", help="print the expected counts as JSON, send nothing")
    args = parser.parse_args()

    events = generator.build_events(args.orders, args.duplicate_rate, args.seed)
    if args.summary:
        print(json.dumps(generator.summarise(events), indent=2))
        return

    errors = schema_errors(events, json.loads(SCHEMA_PATH.read_text()))
    if errors:
        print("\n".join(errors[:20]), file=sys.stderr)
        sys.exit(f"{len(errors)} schema errors: nothing sent")

    if args.dry_run:
        for event in events:
            print(json.dumps(event))
        print(f"{len(events)} events match the schema (dry run, nothing sent)", file=sys.stderr)
        return
    if not args.namespace:
        sys.exit("Give --namespace or set EVENTHUBS_NAMESPACE")
    produce(args.namespace, args.topic, events)


if __name__ == "__main__":
    main()

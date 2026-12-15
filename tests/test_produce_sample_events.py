"""Tests for the sample event generator. They run without Kafka or any network access."""

import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path

import jsonschema
import pytest

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = json.loads((ROOT / "schemas" / "order_event.schema.json").read_text())

spec = importlib.util.spec_from_file_location("producer", ROOT / "scripts" / "produce_sample_events.py")
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


@pytest.fixture(scope="module")
def events():
    return producer.build_events(order_count=200, duplicate_rate=0.05, seed=7)


def test_every_event_matches_the_registered_schema(events):
    validator = jsonschema.Draft7Validator(SCHEMA)
    for event in events:
        validator.validate(event)


def test_events_are_in_event_time_order(events):
    times = [datetime.fromisoformat(e["event_time"]) for e in events]
    assert times == sorted(times)


def test_each_order_follows_a_valid_lifecycle(events):
    by_order = {}
    for event in events:
        by_order.setdefault(event["order_id"], []).append(event["event_type"])
    allowed = (["CREATED", "PAID", "SHIPPED"], ["CREATED", "CANCELLED"])
    for types in by_order.values():
        unique_in_order = list(dict.fromkeys(types))
        assert unique_in_order in allowed


def test_duplicates_repeat_the_same_event_id(events):
    ids = [e["event_id"] for e in events]
    duplicated = {i for i in ids if ids.count(i) > 1}
    assert duplicated, "expected some deliberate duplicates for the dbt de-duplication to remove"
    for event_id in duplicated:
        copies = [e for e in events if e["event_id"] == event_id]
        assert all(c == copies[0] for c in copies)


def test_same_seed_and_start_give_the_same_events():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    first = producer.build_events(order_count=20, duplicate_rate=0.1, seed=1, start=start)
    second = producer.build_events(order_count=20, duplicate_rate=0.1, seed=1, start=start)
    assert first == second


def test_no_duplicates_when_rate_is_zero():
    events = producer.build_events(order_count=50, duplicate_rate=0.0, seed=3)
    ids = [e["event_id"] for e in events]
    assert len(ids) == len(set(ids))


def test_summary_counts_match_the_events(events):
    summary = producer.summarise(events)
    ids = [e["event_id"] for e in events]
    assert summary["total_events"] == len(events)
    assert summary["unique_events"] == len(set(ids))
    assert summary["duplicate_events"] == len(ids) - len(set(ids))
    assert summary["orders"] == 200
    assert summary["customers"] == len({e["customer_id"] for e in events})
    cancelled = {e["order_id"] for e in events if e["event_type"] == "CANCELLED"}
    assert summary["cancelled_orders"] == len(cancelled)


def test_summary_does_not_depend_on_start_time():
    # Re-running the producer later must give the same expected counts (the verify step relies on it).
    early = producer.build_events(order_count=50, duplicate_rate=0.05, seed=3, start=datetime(2026, 1, 1, tzinfo=UTC))
    late = producer.build_events(order_count=50, duplicate_rate=0.05, seed=3, start=datetime(2026, 6, 1, tzinfo=UTC))
    assert producer.summarise(early) == producer.summarise(late)
    assert {e["event_id"] for e in early} == {e["event_id"] for e in late}

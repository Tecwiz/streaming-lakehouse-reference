#!/usr/bin/env python3
"""Load the sample order events into the stand-in landing table, as the only writer (ADR 0010).

Without a Confluent account there is no Tableflow to publish the topic. This script plays its part:
it signs in with key-pair authentication as LAKEHOUSE_LOADER, the one role that can write to
LAKEHOUSE.LANDING.ORDERS_EVENTS_V1 (snowflake/04s), and appends the same events the producer would
send, with the Kafka metadata columns Tableflow adds. Everything after landing (grants, dbt, masking,
verify) then runs exactly as it would on the Tableflow table.

Each run appends one whole copy of the events with new offsets, like re-running the producer, so the
verify script's "whole number of producer runs" check still holds.

Configuration comes from environment variables:
  SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH

Example:
  python scripts/load_landing_standin.py --orders 300
  python scripts/load_landing_standin.py --orders 300 --dry-run    # print the first rows, load nothing
"""

from __future__ import annotations

import argparse
import importlib.util
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TABLE = "LAKEHOUSE.LANDING.ORDERS_EVENTS_V1"
ROLE = "LAKEHOUSE_LOADER"
WAREHOUSE = "LAKEHOUSE_WH"
PAYLOAD = [
    "event_id",
    "event_type",
    "event_time",
    "order_id",
    "customer_id",
    "customer_email",
    "currency",
    "total_amount",
    "item_count",
    "channel",
]
COLUMNS = [c.upper() for c in PAYLOAD] + ['"$$partition"', '"$$offset"', '"$$timestamp"']


def _load_generator():
    spec = importlib.util.spec_from_file_location(
        "produce_sample_events", ROOT / "scripts" / "produce_sample_events.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generator = _load_generator()


def build_rows(events: list[dict], first_offset: int, loaded_at: datetime) -> list[tuple]:
    """One row per event: the payload, then partition 0 and consecutive offsets, as Tableflow would add."""
    stamp = loaded_at.isoformat(timespec="microseconds")
    return [
        (*(event[c] for c in PAYLOAD), 0, first_offset + i, stamp)
        for i, event in enumerate(events)
    ]  # fmt: skip


def insert_sql() -> str:
    placeholders = ", ".join(["%s"] * len(COLUMNS))
    return f"INSERT INTO {TABLE} ({', '.join(COLUMNS)}) VALUES ({placeholders})"


def load(rows_for: callable) -> None:  # pragma: no cover - needs a live account
    import snowflake.connector

    def env(name: str) -> str:
        value = os.environ.get(name)
        if not value:
            sys.exit(f"Missing environment variable {name}")
        return value

    con = snowflake.connector.connect(
        account=env("SNOWFLAKE_ACCOUNT"),
        user=env("SNOWFLAKE_USER"),
        private_key_file=env("SNOWFLAKE_PRIVATE_KEY_PATH"),
        role=ROLE,
        warehouse=WAREHOUSE,
        session_parameters={"QUERY_TAG": "streaming-lakehouse-standin-loader"},
    )
    try:
        cur = con.cursor()
        cur.execute("USE SECONDARY ROLES NONE")  # write only with the loader role's own grants
        cur.execute(f'SELECT COALESCE(MAX("$$offset") + 1, 0) FROM {TABLE}')
        first_offset = int(cur.fetchone()[0])
        rows = rows_for(first_offset)
        cur.executemany(insert_sql(), rows)
        cur.execute(f"SELECT COUNT(*) FROM {TABLE}")
        print(f"Loaded {len(rows)} events from offset {first_offset}; {TABLE} now has {cur.fetchone()[0]} rows")
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--duplicate-rate", type=float, default=0.02)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true", help="print the first rows, load nothing")
    args = parser.parse_args()

    events = generator.build_events(args.orders, args.duplicate_rate, args.seed)
    now = datetime.now(UTC)
    if args.dry_run:
        for row in build_rows(events, 0, now)[:5]:
            print(row)
        print(f"{len(events)} events (dry run, nothing loaded)", file=sys.stderr)
        return
    load(lambda first_offset: build_rows(events, first_offset, now))


if __name__ == "__main__":
    main()

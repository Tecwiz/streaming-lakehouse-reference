#!/usr/bin/env python3
"""Read a Tableflow Iceberg table on Confluent-managed storage with DuckDB, and check the dbt results.

Confluent-managed storage can only be read with credentials that Tableflow's Iceberg REST catalog
vends, and Snowflake cannot use them, so this run reads the table with DuckDB (ADR 0009). The script
has three steps, each safe to run again:

  wait      poll the Iceberg table through the catalog until every produced event has landed
  snapshot  copy the Iceberg table into a local DuckDB file (landing.orders_events_v1) for dbt
  verify    compare landing, staging and marts with the counts the sample generator predicts

Configuration comes from environment variables, so no secret is passed on the command line:
  TABLEFLOW_API_KEY, TABLEFLOW_API_SECRET   a Tableflow API key (OAuth client ID and secret)
  TABLEFLOW_CATALOG_ENDPOINT                https://tableflow.<region>.aws.confluent.cloud/iceberg/catalog/
                                            organizations/<org-id>/environments/<env-id>
  KAFKA_CLUSTER                             lkc-..., the Iceberg namespace Tableflow uses
  LAKEHOUSE_DUCKDB_PATH                     local DuckDB file that dbt also uses

Example:
  python scripts/produce_sample_events.py --summary --orders 300 > expected.json
  python scripts/verify_duckdb.py wait --expected expected.json --minutes 20
  python scripts/verify_duckdb.py snapshot
  dbt build --project-dir dbt --target duckdb
  python scripts/verify_duckdb.py verify --expected expected.json

Exit code 0 means every check passed. Each check prints one PASS or FAIL line.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

CATALOG_ALIAS = "tableflow"
LOCAL_LANDING = "landing.orders_events_v1"
STAGING = "staging.stg_orders__events"
FCT_ORDERS = "marts.fct_orders"
DIM_CUSTOMER = "marts.dim_customer"


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    expect: Callable[[object], bool]
    expect_text: str


def quote_ident(name: str) -> str:
    """Double-quote an identifier for DuckDB (topic names contain dots, cluster IDs contain hyphens)."""
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def iceberg_table(cluster_id: str, topic: str) -> str:
    """Tableflow publishes each topic as <catalog>.<cluster ID>.<topic name>."""
    return f"{CATALOG_ALIAS}.{quote_ident(cluster_id)}.{quote_ident(topic)}"


def attach_statements(endpoint: str, client_id: str, client_secret: str) -> list[str]:
    """SQL that attaches Tableflow's Iceberg REST catalog, following Confluent's DuckDB guide.

    The secret is TEMPORARY (in memory only) and is never printed.
    """
    endpoint = endpoint.rstrip("/")
    return [
        "INSTALL httpfs",
        "LOAD httpfs",
        "INSTALL iceberg",
        "LOAD iceberg",
        "CREATE OR REPLACE TEMPORARY SECRET tableflow_secret (TYPE ICEBERG, "
        f"CLIENT_ID {quote_literal(client_id)}, CLIENT_SECRET {quote_literal(client_secret)}, "
        f"ENDPOINT {quote_literal(endpoint)}, OAUTH2_SCOPE 'catalog')",
        f"ATTACH IF NOT EXISTS 'warehouse' AS {CATALOG_ALIAS} "
        f"(TYPE ICEBERG, SECRET tableflow_secret, ENDPOINT {quote_literal(endpoint)})",
    ]


def landing_ok(count: object, total: int) -> bool:
    """Landing holds whole producer runs: a positive multiple of the events one run sends."""
    return int(count) > 0 and int(count) % total == 0


def build_checks(expected: dict) -> list[Check]:
    total = expected["total_events"]
    return [
        Check(
            "landing snapshot holds every produced event (a whole number of producer runs)",
            f"SELECT COUNT(*) FROM {LOCAL_LANDING}",
            lambda v: landing_ok(v, total),
            f"a positive multiple of {total}",
        ),
        Check(
            "staging has one row per unique event",
            f"SELECT COUNT(*) FROM {STAGING}",
            lambda v: int(v) == expected["unique_events"],
            str(expected["unique_events"]),
        ),
        Check(
            "staging has no duplicate event_id",
            f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {STAGING}",
            lambda v: int(v) == 0,
            "0",
        ),
        Check(
            "fct_orders has one row per order",
            f"SELECT COUNT(*) FROM {FCT_ORDERS}",
            lambda v: int(v) == expected["orders"],
            str(expected["orders"]),
        ),
        Check(
            "fct_orders shows the expected cancelled orders",
            f"SELECT COUNT(*) FROM {FCT_ORDERS} WHERE current_status = 'CANCELLED'",
            lambda v: int(v) == expected["cancelled_orders"],
            str(expected["cancelled_orders"]),
        ),
        Check(
            "dim_customer has one row per customer",
            f"SELECT COUNT(*) FROM {DIM_CUSTOMER}",
            lambda v: int(v) == expected["customers"],
            str(expected["customers"]),
        ),
    ]


def run_checks(checks: list[Check], execute: Callable[[str], object]) -> list[tuple[Check, bool, str]]:
    """Run each check with `execute(sql)`, which returns the first value or raises on a database error."""
    results = []
    for check in checks:
        try:
            value = execute(check.sql)
        except Exception as err:  # noqa: BLE001 - any database error is a result here
            message = str(err).splitlines()[0][:200] if str(err) else type(err).__name__
            results.append((check, False, f"error: {message}"))
            continue
        if check.expect(value):
            results.append((check, True, f"got {value}"))
        else:
            results.append((check, False, f"got {value}, expected {check.expect_text}"))
    return results


def wait_for_landing(
    count: Callable[[], object],
    total: int,
    minutes: float,
    poll_seconds: float = 30,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[bool, str]:
    """Poll the Iceberg table until it holds whole producer runs, or give up after `minutes`."""
    deadline = clock() + minutes * 60
    last = "no answer yet"
    while True:
        try:
            value = count()
            last = f"got {value}"
            if landing_ok(value, total):
                return True, last
        except Exception as err:  # noqa: BLE001 - the table may not exist until Tableflow commits
            last = f"not readable yet: {str(err).splitlines()[0][:160]}"
        if clock() >= deadline:
            return False, f"{last}, expected a positive multiple of {total}"
        print(f"waiting: {last}", file=sys.stderr)
        sleep(poll_seconds)


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"Missing environment variable {name}")
    return value


def connect(attach: bool):  # pragma: no cover - needs DuckDB and, with attach, a live catalog
    import duckdb

    con = duckdb.connect(env("LAKEHOUSE_DUCKDB_PATH"))
    if attach:
        for sql in attach_statements(
            env("TABLEFLOW_CATALOG_ENDPOINT"), env("TABLEFLOW_API_KEY"), env("TABLEFLOW_API_SECRET")
        ):
            con.execute(sql)
    return con


def first_value(con, sql: str) -> object:  # pragma: no cover - thin wrapper
    row = con.execute(sql).fetchone()
    return None if row is None else row[0]


def main() -> None:  # pragma: no cover - exercised in the live run
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["wait", "snapshot", "verify", "columns"])
    parser.add_argument("--expected", type=Path, help="JSON from produce_sample_events.py --summary")
    parser.add_argument("--topic", default="orders.events.v1")
    parser.add_argument("--minutes", type=float, default=20, help="how long 'wait' keeps polling")
    args = parser.parse_args()

    if args.step in ("wait", "verify") and args.expected is None:
        sys.exit("--expected is required for this step")
    source = iceberg_table(os.environ.get("KAFKA_CLUSTER", ""), args.topic) if args.step != "verify" else ""
    if args.step != "verify" and not os.environ.get("KAFKA_CLUSTER"):
        sys.exit("Missing environment variable KAFKA_CLUSTER")

    con = connect(attach=args.step != "verify")
    if args.step == "columns":
        for name, dtype, *_ in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall():
            print(f"{name}\t{dtype}")
        return
    if args.step == "wait":
        total = json.loads(args.expected.read_text())["total_events"]
        passed, detail = wait_for_landing(
            lambda: first_value(con, f"SELECT COUNT(*) FROM {source}"), total, args.minutes
        )
        print(f"{'PASS' if passed else 'FAIL'}  Tableflow wrote every produced event to the Iceberg table: {detail}")
        sys.exit(0 if passed else 1)
    if args.step == "snapshot":
        con.execute("CREATE SCHEMA IF NOT EXISTS landing")
        con.execute(f"CREATE OR REPLACE TABLE {LOCAL_LANDING} AS SELECT * FROM {source}")
        print(f"Copied {first_value(con, f'SELECT COUNT(*) FROM {LOCAL_LANDING}')} rows into {LOCAL_LANDING}")
        return

    results = run_checks(build_checks(json.loads(args.expected.read_text())), lambda sql: first_value(con, sql))
    for check, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}  {check.name}: {detail}")
    failed = sum(not passed for _, passed, _ in results)
    print(f"{len(results) - failed} of {len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

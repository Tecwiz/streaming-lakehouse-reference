#!/usr/bin/env python3
"""Check a live deployment of the pattern in Snowflake against the counts the sample generator predicts.

Run it after `dbt build` (the dim_customer post-hook applies the masking policy). It connects with
key-pair authentication (see docs/adr/0007) and only reads, except for two INSERT statements that are
expected to fail: they prove the landing layer cannot be written from Snowflake (ADR 0003).

Configuration comes from environment variables:
  SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH

Example:
  python scripts/produce_sample_events.py --summary --orders 300 > expected.json
  python scripts/verify_snowflake.py --expected expected.json

Exit code 0 means every check passed. Each check prints one PASS or FAIL line.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

LANDING = "LAKEHOUSE.LANDING.ORDERS_EVENTS_V1"
STAGING = "LAKEHOUSE.STAGING.STG_ORDERS__EVENTS"
FCT_ORDERS = "LAKEHOUSE.MARTS.FCT_ORDERS"
DIM_CUSTOMER = "LAKEHOUSE.MARTS.DIM_CUSTOMER"
WAREHOUSE = "LAKEHOUSE_WH"


@dataclass(frozen=True)
class Check:
    name: str
    role: str
    sql: str
    # For a query that should succeed: a test on the first value of the first row.
    expect: Callable[[object], bool] | None = None
    expect_text: str = ""
    # For a statement that should be refused by Snowflake.
    expect_error: bool = False


def build_checks(expected: dict) -> list[Check]:
    total = expected["total_events"]
    return [
        Check(
            "landing holds every produced event (a whole number of producer runs)",
            "LAKEHOUSE_ADMIN",
            f"SELECT COUNT(*) FROM {LANDING}",
            lambda v: int(v) > 0 and int(v) % total == 0,
            f"a positive multiple of {total}",
        ),
        Check(
            "staging has one row per unique event",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT(*) FROM {STAGING}",
            lambda v: int(v) == expected["unique_events"],
            str(expected["unique_events"]),
        ),
        Check(
            "staging has no duplicate event_id",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {STAGING}",
            lambda v: int(v) == 0,
            "0",
        ),
        Check(
            "fct_orders has one row per order",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT(*) FROM {FCT_ORDERS}",
            lambda v: int(v) == expected["orders"],
            str(expected["orders"]),
        ),
        Check(
            "fct_orders shows the expected cancelled orders",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT(*) FROM {FCT_ORDERS} WHERE current_status = 'CANCELLED'",
            lambda v: int(v) == expected["cancelled_orders"],
            str(expected["cancelled_orders"]),
        ),
        Check(
            "dim_customer has one row per customer",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT(*) FROM {DIM_CUSTOMER}",
            lambda v: int(v) == expected["customers"],
            str(expected["customers"]),
        ),
        Check(
            "reader sees only masked email addresses",
            "LAKEHOUSE_READER",
            f"SELECT COUNT_IF(customer_email NOT LIKE '****@%') FROM {DIM_CUSTOMER}",
            lambda v: int(v) == 0,
            "0 unmasked rows",
        ),
        Check(
            "transformer sees real email addresses",
            "LAKEHOUSE_TRANSFORMER",
            f"SELECT COUNT_IF(customer_email LIKE '****@%') FROM {DIM_CUSTOMER}",
            lambda v: int(v) == 0,
            "0 masked rows",
        ),
        Check(
            "reader cannot read the landing layer",
            "LAKEHOUSE_READER",
            f"SELECT COUNT(*) FROM {LANDING}",
            expect_error=True,
        ),
        Check(
            "transformer cannot write to the landing layer",
            "LAKEHOUSE_TRANSFORMER",
            f"INSERT INTO {LANDING} (event_id) VALUES ('verify-should-fail')",
            expect_error=True,
        ),
        Check(
            "admin cannot write to the landing layer either (Tableflow is the only writer)",
            "LAKEHOUSE_ADMIN",
            f"INSERT INTO {LANDING} (event_id) VALUES ('verify-should-fail')",
            expect_error=True,
        ),
    ]


def run_checks(checks: list[Check], execute: Callable[[str, str], object]) -> list[tuple[Check, bool, str]]:
    """Run each check with `execute(role, sql)`, which returns the first value or raises on a database error."""
    results = []
    for check in checks:
        try:
            value = execute(check.role, check.sql)
        except Exception as err:  # noqa: BLE001 - any database error is a result here
            message = str(err).splitlines()[0][:200] if str(err) else type(err).__name__
            if check.expect_error:
                results.append((check, True, f"refused as expected: {message}"))
            else:
                results.append((check, False, f"error: {message}"))
            continue
        if check.expect_error:
            results.append((check, False, f"expected Snowflake to refuse this, but it returned {value!r}"))
        elif check.expect is not None and check.expect(value):
            results.append((check, True, f"got {value}"))
        else:
            results.append((check, False, f"got {value}, expected {check.expect_text}"))
    return results


def snowflake_executor() -> Callable[[str, str], object]:  # pragma: no cover - needs a real account
    import snowflake.connector

    def env(name: str) -> str:
        value = os.environ.get(name)
        if not value:
            sys.exit(f"Missing environment variable {name}")
        return value

    connections: dict[str, object] = {}

    def execute(role: str, sql: str) -> object:
        if role not in connections:
            connections[role] = snowflake.connector.connect(
                account=env("SNOWFLAKE_ACCOUNT"),
                user=env("SNOWFLAKE_USER"),
                private_key_file=env("SNOWFLAKE_PRIVATE_KEY_PATH"),
                role=role,
                warehouse=WAREHOUSE,
                session_parameters={"QUERY_TAG": "streaming-lakehouse-verify"},
            )
            # Newer Snowflake users default to all secondary roles, which would let the reader session use
            # the transformer's grants and see unmasked data. Each check must run with its one role only.
            connections[role].cursor().execute("USE SECONDARY ROLES NONE")
        cursor = connections[role].cursor()
        try:
            cursor.execute(sql)
            row = cursor.fetchone()
            return None if row is None else row[0]
        finally:
            cursor.close()

    return execute


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--expected", required=True, type=Path, help="JSON from produce_sample_events.py --summary")
    args = parser.parse_args()

    expected = json.loads(args.expected.read_text())
    results = run_checks(build_checks(expected), snowflake_executor())
    for check, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}  {check.name} [{check.role}]: {detail}")
    failed = sum(not passed for _, passed, _ in results)
    print(f"{len(results) - failed} of {len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

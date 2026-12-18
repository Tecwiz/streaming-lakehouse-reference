#!/usr/bin/env python3
"""Check a live run of the Azure variant in Microsoft Fabric against the counts the sample generator predicts.

Run it after `dbt build` in azure/dbt. It connects to the Fabric Warehouse SQL endpoint with an Entra ID
token from the Azure CLI (run `az login` first), so no password or key is needed. It only reads, except
for one INSERT that is expected to fail: it proves the landing table cannot be written from SQL (ADR 0011).

Configuration:
  FABRIC_SQL_ENDPOINT   the Warehouse's SQL connection string host, for example
                        abc123.datawarehouse.fabric.microsoft.com
  --warehouse / --lakehouse / --table   item names, if you changed them from the runbook's

Examples:
  python azure/scripts/produce_to_event_hubs.py --summary --orders 300 > expected.json
  python azure/scripts/verify_fabric.py --expected expected.json --wait-for-landing 20   # Stage 5
  python azure/scripts/verify_fabric.py --expected expected.json --describe-landing      # column names
  python azure/scripts/verify_fabric.py --expected expected.json                         # Stage 6

Exit code 0 means every check passed. Each check prints one PASS or FAIL line.
"""

from __future__ import annotations

import argparse
import json
import os
import struct
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

# pyodbc connection attribute for an Entra ID access token (SQL_COPT_SS_ACCESS_TOKEN).
SQL_COPT_SS_ACCESS_TOKEN = 1256
SQL_SCOPE = "https://database.windows.net/.default"


@dataclass(frozen=True)
class Names:
    warehouse: str = "lakehouse_wh"
    lakehouse: str = "lakehouse_landing"
    table: str = "orders_events"

    @property
    def landing(self) -> str:
        return f"[{self.lakehouse}].[dbo].[{self.table}]"


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    # For a query that should succeed: a test on the first value of the first row.
    expect: Callable[[object], bool] | None = None
    expect_text: str = ""
    # For a statement that Fabric should refuse.
    expect_error: bool = False


def landing_check(expected: dict, names: Names) -> Check:
    total = expected["total_events"]
    return Check(
        "landing holds every produced event (a whole number of producer runs)",
        f"SELECT COUNT(*) FROM {names.landing}",
        lambda v: int(v) > 0 and int(v) % total == 0,
        f"a positive multiple of {total}",
    )


def build_checks(expected: dict, names: Names) -> list[Check]:
    return [
        landing_check(expected, names),
        Check(
            "staging has one row per unique event",
            "SELECT COUNT(*) FROM [staging].[stg_orders__events]",
            lambda v: int(v) == expected["unique_events"],
            str(expected["unique_events"]),
        ),
        Check(
            "staging has no duplicate event_id",
            "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM [staging].[stg_orders__events]",
            lambda v: int(v) == 0,
            "0",
        ),
        Check(
            "fct_orders has one row per order",
            "SELECT COUNT(*) FROM [marts].[fct_orders]",
            lambda v: int(v) == expected["orders"],
            str(expected["orders"]),
        ),
        Check(
            "fct_orders shows the expected cancelled orders",
            "SELECT COUNT(*) FROM [marts].[fct_orders] WHERE current_status = 'CANCELLED'",
            lambda v: int(v) == expected["cancelled_orders"],
            str(expected["cancelled_orders"]),
        ),
        Check(
            "dim_customer has one row per customer",
            "SELECT COUNT(*) FROM [marts].[dim_customer]",
            lambda v: int(v) == expected["customers"],
            str(expected["customers"]),
        ),
        Check(
            "dim_customer.customer_email has the email() mask (set by the dbt post-hook)",
            "SELECT COUNT(*) FROM sys.masked_columns "
            "WHERE object_id = OBJECT_ID('marts.dim_customer') AND name = 'customer_email' "
            "AND masking_function = 'email()'",
            lambda v: int(v) == 1,
            "1",
        ),
        Check(
            "the landing table cannot be written from SQL (Eventstream is the only writer)",
            f"INSERT INTO {names.landing} (event_id) VALUES ('verify-should-fail')",
            expect_error=True,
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
            if check.expect_error:
                results.append((check, True, f"refused as expected: {message}"))
            else:
                results.append((check, False, f"error: {message}"))
            continue
        if check.expect_error:
            results.append((check, False, f"expected Fabric to refuse this, but it returned {value!r}"))
        elif check.expect is not None and check.expect(value):
            results.append((check, True, f"got {value}"))
        else:
            results.append((check, False, f"got {value}, expected {check.expect_text}"))
    return results


def wait_for_landing(
    check: Check,
    execute: Callable[[str], object],
    minutes: float,
    poll_seconds: float = 30,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[Check, bool, str]:
    """Re-run the landing check until it passes or `minutes` have gone by. Eventstream writes in batches."""
    deadline = clock() + minutes * 60
    while True:
        result = run_checks([check], execute)[0]
        if result[1] or clock() >= deadline:
            return result
        print(f"waiting: {result[2]}", file=sys.stderr)
        sleep(poll_seconds)


def access_token_struct(token: str) -> bytes:
    """Pack an access token the way the Microsoft ODBC driver expects it: length, then UTF-16-LE bytes."""
    raw = token.encode("utf-16-le")
    return struct.pack(f"<I{len(raw)}s", len(raw), raw)


def connection_string(server: str, database: str) -> str:
    host = server.strip().removeprefix("tcp:").split(",")[0]
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{host},1433;Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=60"
    )


def fabric_executor(database: str) -> Callable[[str], object]:  # pragma: no cover - needs a live workspace
    import pyodbc
    from azure.identity import AzureCliCredential

    server = os.environ.get("FABRIC_SQL_ENDPOINT")
    if not server:
        sys.exit("Missing environment variable FABRIC_SQL_ENDPOINT")
    token = AzureCliCredential().get_token(SQL_SCOPE).token
    connection = pyodbc.connect(
        connection_string(server, database),
        attrs_before={SQL_COPT_SS_ACCESS_TOKEN: access_token_struct(token)},
        autocommit=True,
    )

    def execute(sql: str) -> object:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            row = cursor.fetchone()
            return None if row is None else row[0]
        finally:
            cursor.close()

    execute.connection = connection  # used by --describe-landing
    return execute


def describe_landing(execute: Callable[[str], object], names: Names) -> None:  # pragma: no cover - live only
    cursor = execute.connection.cursor()
    cursor.execute(
        f"SELECT COLUMN_NAME, DATA_TYPE FROM [{names.lakehouse}].INFORMATION_SCHEMA.COLUMNS "
        f"WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
        names.table,
    )
    for column, data_type in cursor.fetchall():
        print(f"{column}\t{data_type}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--expected", required=True, type=Path, help="JSON from produce_to_event_hubs.py --summary")
    parser.add_argument("--warehouse", default=Names.warehouse)
    parser.add_argument("--lakehouse", default=Names.lakehouse)
    parser.add_argument("--table", default=Names.table)
    parser.add_argument("--wait-for-landing", type=float, metavar="MINUTES", help="only check landing, waiting")
    parser.add_argument("--describe-landing", action="store_true", help="print the landing table's columns")
    args = parser.parse_args()

    names = Names(args.warehouse, args.lakehouse, args.table)
    expected = json.loads(args.expected.read_text())
    execute = fabric_executor(names.warehouse)

    if args.describe_landing:
        describe_landing(execute, names)
        return
    if args.wait_for_landing is not None:
        results = [wait_for_landing(landing_check(expected, names), execute, args.wait_for_landing)]
    else:
        results = run_checks(build_checks(expected, names), execute)

    for check, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}  {check.name}: {detail}")
    failed = sum(not passed for _, passed, _ in results)
    print(f"{len(results) - failed} of {len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

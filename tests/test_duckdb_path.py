"""Tests for the Confluent-managed storage path (ADR 0009). They run without Confluent or any network.

The last test builds the real dbt project on DuckDB against a fake landing table shaped like a Tableflow
table, then runs the verify checks. It runs when dbt-duckdb is installed (CI installs it).
"""

import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look the module up by name
    spec.loader.exec_module(module)
    return module


verify = load("verify_duckdb")
generator = load("produce_sample_events")

EXPECTED = {
    "total_events": 10,
    "unique_events": 9,
    "duplicate_events": 1,
    "orders": 3,
    "cancelled_orders": 1,
    "customers": 2,
}


def test_iceberg_table_name_quotes_cluster_and_topic():
    assert verify.iceberg_table("lkc-abc123", "orders.events.v1") == 'tableflow."lkc-abc123"."orders.events.v1"'


def test_identifiers_and_literals_are_escaped():
    assert verify.quote_ident('a"b') == '"a""b"'
    assert verify.quote_literal("it's") == "'it''s'"


def test_attach_follows_confluent_guide_and_keeps_the_secret_in_memory():
    sql = verify.attach_statements("https://tableflow.eu-west-2.aws.confluent.cloud/x/", "KEY", "SEC'RET")
    secret = next(s for s in sql if "SECRET tableflow_secret (" in s)
    assert "TEMPORARY" in secret and "TYPE ICEBERG" in secret and "OAUTH2_SCOPE 'catalog'" in secret
    assert "CLIENT_SECRET 'SEC''RET'" in secret
    attach = sql[-1]
    assert "TYPE ICEBERG" in attach and "ENDPOINT 'https://tableflow.eu-west-2.aws.confluent.cloud/x'" in attach


@pytest.mark.parametrize(("count", "ok"), [(10, True), (30, True), (0, False), (15, False)])
def test_landing_must_hold_whole_producer_runs(count, ok):
    assert verify.landing_ok(count, 10) is ok


def test_checks_pass_and_fail_on_the_right_values():
    good = {
        verify.LOCAL_LANDING: 20,
        "COUNT(DISTINCT": 0,
        "CANCELLED": 1,
        verify.FCT_ORDERS: 3,
        verify.DIM_CUSTOMER: 2,
        verify.STAGING: 9,
    }

    def execute(sql, values=good):
        for fragment, value in values.items():
            if fragment in sql:
                return value
        raise AssertionError(sql)

    results = verify.run_checks(verify.build_checks(EXPECTED), execute)
    assert all(passed for _, passed, _ in results) and len(results) == 6

    bad = {**good, verify.FCT_ORDERS: 4}
    results = verify.run_checks(verify.build_checks(EXPECTED), lambda sql: execute(sql, bad))
    failed = [check.name for check, passed, _ in results if not passed]
    assert len(failed) == 1 and "one row per order" in failed[0]


def test_a_query_error_is_a_failure_not_a_crash():
    def broken(_sql):
        raise RuntimeError("Catalog Error: Table with name stg_orders__events does not exist!")

    results = verify.run_checks(verify.build_checks(EXPECTED)[:1], broken)
    assert results[0][1] is False and "does not exist" in results[0][2]


def test_wait_polls_through_errors_until_the_events_arrive():
    answers = iter([RuntimeError("table not found"), 0, 10])
    now = [0.0]

    def count():
        value = next(answers)
        if isinstance(value, Exception):
            raise value
        return value

    passed, detail = verify.wait_for_landing(
        count, 10, minutes=5, sleep=lambda s: now.__setitem__(0, now[0] + s), clock=lambda: now[0]
    )
    assert passed and detail == "got 10"


def test_wait_gives_up_at_the_deadline():
    now = [0.0]
    passed, detail = verify.wait_for_landing(
        lambda: 0, 10, minutes=1, sleep=lambda s: now.__setitem__(0, now[0] + s), clock=lambda: now[0]
    )
    assert not passed and "expected a positive multiple of 10" in detail


@pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt is not installed")
def test_dbt_project_builds_on_duckdb_and_verify_passes(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.adapters.duckdb")

    events = generator.build_events(60, 0.05, 7)
    expected = generator.summarise(events)
    db = tmp_path / "lake.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA landing")
    # Same shape as a Tableflow table: payload columns plus the $$-prefixed Kafka metadata columns.
    con.execute(
        "CREATE TABLE landing.orders_events_v1 (event_id VARCHAR, event_type VARCHAR, event_time VARCHAR, "
        "order_id VARCHAR, customer_id VARCHAR, customer_email VARCHAR, currency VARCHAR, total_amount DOUBLE, "
        'item_count BIGINT, channel VARCHAR, "$$partition" INTEGER, "$$offset" BIGINT, "$$timestamp" TIMESTAMPTZ)'
    )
    rows = [
        (
            *(e[k] for k in ("event_id", "event_type", "event_time", "order_id", "customer_id", "customer_email")),
            e["currency"],
            e["total_amount"],
            e["item_count"],
            e["channel"],
            0,
            run * len(events) + i,
            "2026-12-27 10:00:00+00",
        )
        for run in range(2)  # two producer runs, as when the producer is re-run
        for i, e in enumerate(events)
    ]
    con.executemany("INSERT INTO landing.orders_events_v1 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    con.close()

    profiles = tmp_path / "profiles"
    profiles.mkdir()
    shutil.copy(ROOT / "dbt" / "profiles.yml.example", profiles / "profiles.yml")
    env = {**os.environ, "LAKEHOUSE_DUCKDB_PATH": str(db), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    build = subprocess.run(
        ["dbt", "build", "--target", "duckdb", "--profiles-dir", str(profiles), "--project-dir", str(ROOT / "dbt"),
         "--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")],
        capture_output=True, text=True, env=env, check=False,
    )  # fmt: skip
    assert build.returncode == 0, build.stdout[-3000:]

    con = duckdb.connect(str(db), read_only=True)
    results = verify.run_checks(verify.build_checks(expected), lambda sql: con.execute(sql).fetchone()[0])
    assert all(passed for _, passed, _ in results), [(c.name, d) for c, p, d in results if not p]

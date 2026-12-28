"""Tests for the scripts used in the real-account run. They run without Snowflake or any network access."""

import importlib.util
import json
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


trust = load("snowflake_trust_tfvars")
verify = load("verify_snowflake")

# Fictional values in the shape Snowflake documents for DESC output.
USER_ARN = "arn:aws:iam::111122223333:user/abc1-s-example"
VOLUME_DESC = [
    {"parent_property": "", "property": "ALLOW_WRITES", "property_type": "Boolean", "property_value": "false"},
    {
        "parent_property": "STORAGE_LOCATIONS",
        "property": "STORAGE_LOCATION_1",
        "property_type": "String",
        "property_value": json.dumps(
            {
                "NAME": "tableflow-s3",
                "STORAGE_PROVIDER": "S3",
                "STORAGE_AWS_IAM_USER_ARN": USER_ARN,
                "STORAGE_AWS_EXTERNAL_ID": "EXAMPLE_SFCRole=1_volume",
            }
        ),
    },
]
CATALOG_DESC = [
    {"property": "CATALOG_SOURCE", "property_type": "String", "property_value": "GLUE"},
    {"property": "GLUE_AWS_IAM_USER_ARN", "property_type": "String", "property_value": USER_ARN},
    {"property": "GLUE_AWS_EXTERNAL_ID", "property_type": "String", "property_value": "EXAMPLE_SFCRole=1_glue"},
]


def test_tfvars_carry_one_user_and_both_external_ids():
    tfvars = trust.build_tfvars(VOLUME_DESC, CATALOG_DESC)
    assert tfvars == {
        "snowflake_iam_user_arn": USER_ARN,
        "snowflake_external_ids": ["EXAMPLE_SFCRole=1_glue", "EXAMPLE_SFCRole=1_volume"],
    }


def test_tfvars_accept_output_wrapped_in_a_list_per_statement():
    tfvars = trust.build_tfvars([VOLUME_DESC], {"result": [CATALOG_DESC]})
    assert tfvars["snowflake_iam_user_arn"] == USER_ARN


def test_different_snowflake_users_are_refused():
    catalog = [dict(r) for r in CATALOG_DESC]
    catalog[1]["property_value"] = "arn:aws:iam::111122223333:user/other-example"
    with pytest.raises(ValueError, match="different IAM users"):
        trust.build_tfvars(VOLUME_DESC, catalog)


def test_missing_values_are_refused():
    with pytest.raises(ValueError, match="STORAGE_AWS_IAM_USER_ARN"):
        trust.build_tfvars([], CATALOG_DESC)


EXPECTED = {
    "total_events": 893,
    "unique_events": 879,
    "duplicate_events": 14,
    "orders": 300,
    "cancelled_orders": 21,
    "customers": 97,
}


def healthy_database(role, sql):
    """A fake Snowflake that behaves as a correct deployment should."""
    if "INSERT INTO" in sql:
        raise RuntimeError("SQL compilation error: Iceberg table is read-only")
    if role == "LAKEHOUSE_READER" and "LANDING" in sql:
        raise RuntimeError("SQL compilation error: Object does not exist or not authorized.")
    if "LANDING" in sql:
        return 893 * 2  # producer run twice
    if "COUNT(*) - COUNT(DISTINCT" in sql or "COUNT_IF" in sql:
        return 0
    if "STG_ORDERS__EVENTS" in sql:
        return 879
    if "CANCELLED" in sql:
        return 21
    if "FCT_ORDERS" in sql:
        return 300
    if "DIM_CUSTOMER" in sql:
        return 97
    raise AssertionError(sql)


def test_every_check_passes_on_a_healthy_deployment():
    results = verify.run_checks(verify.build_checks(EXPECTED), healthy_database)
    assert [detail for _, passed, detail in results if not passed] == []
    assert len(results) == 11


def test_a_writable_landing_table_fails_the_run():
    def writable(role, sql):
        return 1 if "INSERT INTO" in sql else healthy_database(role, sql)

    results = verify.run_checks(verify.build_checks(EXPECTED), writable)
    failed = [check.name for check, passed, _ in results if not passed]
    assert failed == [
        "transformer cannot write to the landing layer",
        "admin cannot write to the landing layer either (Tableflow is the only writer)",
    ]


def test_unmasked_email_for_the_reader_fails_the_run():
    def leaky(role, sql):
        if role == "LAKEHOUSE_READER" and "COUNT_IF" in sql:
            return 97
        return healthy_database(role, sql)

    results = verify.run_checks(verify.build_checks(EXPECTED), leaky)
    assert [c.name for c, passed, _ in results if not passed] == ["reader sees only masked email addresses"]


def test_missing_rows_in_landing_fail_the_run():
    def partial(role, sql):
        return (
            500
            if "LANDING" in sql and role != "LAKEHOUSE_READER" and "INSERT" not in sql
            else healthy_database(role, sql)
        )

    results = verify.run_checks(verify.build_checks(EXPECTED), partial)
    assert not results[0][1]
    assert "positive multiple of 893" in results[0][2]


def test_unexpected_database_errors_fail_the_check():
    def broken(role, sql):
        raise RuntimeError("Warehouse 'LAKEHOUSE_WH' does not exist")

    results = verify.run_checks(verify.build_checks(EXPECTED), broken)
    # Only the three checks that expect a refusal pass; every other check fails.
    assert sum(passed for _, passed, _ in results) == 3


# Stand-in loader (ADR 0010)

loader = load("load_landing_standin")


def test_standin_rows_carry_payload_and_kafka_metadata():
    events = loader.generator.build_events(5, 0.0, 3)
    from datetime import UTC, datetime

    rows = loader.build_rows(events, 100, datetime(2026, 12, 28, 10, 0, tzinfo=UTC))
    assert len(rows) == len(events)
    assert all(len(r) == len(loader.COLUMNS) for r in rows)
    assert [r[-2] for r in rows] == list(range(100, 100 + len(events)))  # consecutive offsets
    assert {r[-3] for r in rows} == {0}  # one partition
    assert rows[0][0] == events[0]["event_id"] and rows[0][-1].startswith("2026-12-28T10:00:00")


def test_standin_insert_names_every_column_and_quotes_the_metadata_columns():
    sql = loader.insert_sql()
    assert sql.startswith("INSERT INTO LAKEHOUSE.LANDING.ORDERS_EVENTS_V1 (")
    assert '"$$partition", "$$offset", "$$timestamp"' in sql
    assert sql.count("%s") == len(loader.COLUMNS)


def test_standin_loads_the_same_events_as_the_producer():
    producer = load("produce_sample_events")
    assert [e["event_id"] for e in loader.generator.build_events(30, 0.02, 42)] == [
        e["event_id"] for e in producer.build_events(30, 0.02, 42)
    ]

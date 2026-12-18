"""Tests for the Azure variant's scripts. They run without Azure, Fabric or any network access."""

import importlib.util
import json
import struct
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = json.loads((ROOT / "schemas" / "order_event.schema.json").read_text())


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "azure" / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look the module up by name
    spec.loader.exec_module(module)
    return module


producer = load("produce_to_event_hubs")
verify = load("verify_fabric")

EXPECTED = {
    "total_events": 10,
    "unique_events": 9,
    "duplicate_events": 1,
    "orders": 3,
    "cancelled_orders": 1,
    "customers": 2,
}


# Producer


@pytest.mark.parametrize(
    "given",
    ["lhref-a1b2c3-ehns", "lhref-a1b2c3-ehns.servicebus.windows.net", "lhref-a1b2c3-ehns.servicebus.windows.net:9093"],
)
def test_bootstrap_server_accepts_a_name_or_a_host(given):
    assert producer.bootstrap_server(given) == "lhref-a1b2c3-ehns.servicebus.windows.net:9093"


def test_token_scope_is_the_namespace_host():
    assert producer.token_scope("lhref-a1b2c3-ehns") == "https://lhref-a1b2c3-ehns.servicebus.windows.net/.default"


def test_kafka_config_uses_oauth_and_no_secrets():
    def callback(_config):
        return "token", 0.0

    config = producer.kafka_config("lhref-a1b2c3-ehns", callback)
    assert config["sasl.mechanisms"] == "OAUTHBEARER"
    assert config["security.protocol"] == "SASL_SSL"
    assert config["oauth_cb"] is callback
    assert not any(key in config for key in ("sasl.username", "sasl.password"))


def test_events_are_the_same_as_the_aws_path():
    aws = producer.generator.build_events(20, 0.05, 42)
    azure = producer.generator.build_events(20, 0.05, 42)
    assert [e["event_id"] for e in aws] == [e["event_id"] for e in azure]


def test_generated_events_match_the_schema():
    events = producer.generator.build_events(50, 0.05, 7)
    assert producer.schema_errors(events, SCHEMA) == []


def test_schema_errors_catch_a_bad_event():
    event = producer.generator.build_events(1, 0.0, 1)[0]
    bad = {**event, "event_type": "LOST", "unexpected": 1}
    errors = producer.schema_errors([bad], SCHEMA)
    assert len(errors) == 2
    assert all(event["event_id"] in e for e in errors)


def test_dry_run_sends_nothing_and_prints_valid_events(capsys, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["produce", "--dry-run", "--orders", "3"])
    monkeypatch.delenv("EVENTHUBS_NAMESPACE", raising=False)
    producer.main()
    out, err = capsys.readouterr()
    events = [json.loads(line) for line in out.splitlines()]
    assert events and producer.schema_errors(events, SCHEMA) == []
    assert "nothing sent" in err


def test_summary_matches_the_generator(capsys, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["produce", "--summary", "--orders", "30"])
    producer.main()
    summary = json.loads(capsys.readouterr().out)
    assert summary == producer.generator.summarise(producer.generator.build_events(30, 0.02, 42))


def test_sending_without_a_namespace_stops_before_connecting(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["produce", "--orders", "2"])
    monkeypatch.delenv("EVENTHUBS_NAMESPACE", raising=False)
    with pytest.raises(SystemExit, match="namespace"):
        producer.main()


# Verify


def fake_database(values, refuse=("INSERT",)):
    """An `execute(sql)` that answers from a list of (fragment, value) pairs and refuses some statements."""

    def execute(sql):
        if sql.lstrip().upper().startswith(refuse):
            raise RuntimeError("The data modification statement is not supported on the SQL analytics endpoint.")
        for fragment, value in values:
            if fragment in sql:
                return value
        raise AssertionError(f"unexpected SQL: {sql}")

    return execute


GOOD = [
    ("[lakehouse_landing].[dbo].[orders_events]", 20),
    ("COUNT(*) - COUNT(DISTINCT event_id)", 0),
    ("[staging].[stg_orders__events]", 9),
    ("current_status = 'CANCELLED'", 1),
    ("[marts].[fct_orders]", 3),
    ("[marts].[dim_customer]", 2),
    ("sys.masked_columns", 1),
]


def test_all_checks_pass_on_a_good_run():
    results = verify.run_checks(verify.build_checks(EXPECTED, verify.Names()), fake_database(GOOD))
    assert [r[1] for r in results] == [True] * len(results)
    assert len(results) == 8


@pytest.mark.parametrize(
    ("fragment", "bad_value", "failing_check"),
    [
        ("[lakehouse_landing].[dbo].[orders_events]", 15, "landing"),
        ("[lakehouse_landing].[dbo].[orders_events]", 0, "landing"),
        ("COUNT(*) - COUNT(DISTINCT event_id)", 1, "no duplicate"),
        ("[marts].[fct_orders]", 4, "one row per order"),
        ("sys.masked_columns", 0, "mask"),
    ],
)
def test_each_wrong_value_fails_its_own_check(fragment, bad_value, failing_check):
    values = [(f, bad_value if f == fragment else v) for f, v in GOOD]
    results = verify.run_checks(verify.build_checks(EXPECTED, verify.Names()), fake_database(values))
    failed = [check.name for check, passed, _ in results if not passed]
    assert len(failed) == 1 and failing_check in failed[0]


def test_a_writable_landing_table_fails():
    writable = fake_database(GOOD + [("INSERT", 1)], refuse=())
    results = verify.run_checks(verify.build_checks(EXPECTED, verify.Names()), writable)
    failed = [(check.name, detail) for check, passed, detail in results if not passed]
    assert len(failed) == 1
    assert "only writer" in failed[0][0] and "expected Fabric to refuse" in failed[0][1]


def test_a_query_error_is_a_failure_not_a_crash():
    def broken(sql):
        raise RuntimeError("Invalid object name 'marts.fct_orders'.")

    results = verify.run_checks(verify.build_checks(EXPECTED, verify.Names())[:2], broken)
    assert [r[1] for r in results] == [False, False]
    assert "Invalid object name" in results[0][2]


def test_custom_names_are_used_in_the_landing_queries():
    names = verify.Names(lakehouse="lh_test", table="events_test")
    sql = [c.sql for c in verify.build_checks(EXPECTED, names)]
    assert "[lh_test].[dbo].[events_test]" in sql[0] and "[lh_test].[dbo].[events_test]" in sql[-1]


def test_wait_for_landing_polls_until_the_count_arrives():
    counts = iter([0, 10, 20])
    now = [0.0]
    result = verify.wait_for_landing(
        verify.landing_check(EXPECTED, verify.Names()),
        lambda _sql: next(counts),
        minutes=5,
        poll_seconds=30,
        sleep=lambda s: now.__setitem__(0, now[0] + s),
        clock=lambda: now[0],
    )
    assert result[1] is True and result[2] == "got 10"


def test_wait_for_landing_gives_up_at_the_deadline():
    now = [0.0]
    result = verify.wait_for_landing(
        verify.landing_check(EXPECTED, verify.Names()),
        lambda _sql: 0,
        minutes=1,
        poll_seconds=30,
        sleep=lambda s: now.__setitem__(0, now[0] + s),
        clock=lambda: now[0],
    )
    assert result[1] is False and now[0] == 60


def test_access_token_is_packed_for_the_odbc_driver():
    packed = verify.access_token_struct("abc")
    (length,) = struct.unpack("<I", packed[:4])
    assert length == 6 and packed[4:] == "abc".encode("utf-16-le")


def test_connection_string_has_encryption_and_no_credentials():
    text = verify.connection_string("abc123.datawarehouse.fabric.microsoft.com", "lakehouse_wh")
    assert "Server=tcp:abc123.datawarehouse.fabric.microsoft.com,1433" in text
    assert "Encrypt=yes" in text and "TrustServerCertificate=no" in text
    assert "PWD" not in text.upper() and "UID" not in text.upper()

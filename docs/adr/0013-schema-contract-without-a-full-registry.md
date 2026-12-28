# ADR 0013: Keep the FULL schema contract on Azure without a FULL-compatible registry

Status: Proposed

## Context

On AWS, Confluent Schema Registry enforces `FULL` compatibility on every published topic, and the serializer rejects events that do not match the schema (ADR 0004). On Azure, the variant sends plain JSON through the Event Hubs Kafka endpoint, and Eventstream infers the lakehouse table's columns from the JSON. Two things are lost:

1. Nothing rejects a bad event at send time.
2. Nothing stops a breaking schema change from being merged.

Event Hubs has its own Schema Registry, but it is not in the path Eventstream reads, and this variant does not rely on it having a `FULL` mode.

## Decision

1. **At send time:** `azure/scripts/produce_to_event_hubs.py` validates every event against `schemas/order_event.schema.json` and sends nothing if any event fails. CI runs the same validation in a dry run.
2. **At merge time:** a `schema-guard` workflow runs [schema-change-guard](https://github.com/Tecwiz/schema-change-guard) on every pull request in `FULL` mode, comparing the schema with the base branch. A breaking change fails the check. The same rule now protects the AWS path before Schema Registry sees the change.
3. **Downstream:** staging casts every column explicitly, so a type drift in the inferred lakehouse table shows up as a dbt test failure rather than silent wrong values.

## Consequences

- The contract lives in the repository, not in a registry, so it only protects producers that use this schema file. A producer outside the repository could still send anything to the event hub. A registry in the send path would close that gap.
- The dbt impact part of schema-change-guard was off at first, because v0.1.0 stopped on dbt models that newer sqlglot releases cannot tokenise. v0.2.1 fixes that, so `.schema-guard.yml` now points at `azure/dbt` and the pull request report lists the staging and mart models a breaking change affects. It scans one dbt project, so the Snowflake models in `dbt/` are not listed; on the AWS path, Schema Registry already refuses the change.
- Stage 0 of the runbook proves the guard passes an unchanged schema and fails a breaking one, without any account.

## Pages checked (December 2026)

- Microsoft Learn, [Add a lakehouse destination to an eventstream](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-destination-lakehouse): columns not in the existing table are dropped, missing columns are written as null, and a change in record shape can lose columns or records.
- Microsoft, [Event Hubs pricing](https://azure.microsoft.com/en-gb/pricing/details/event-hubs/): Schema Registry is available on Standard and above.

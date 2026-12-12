# ADR 0004: FULL schema compatibility on every published topic

Status: Accepted

## Context

When a producer registers a schema change that Tableflow cannot apply to the Iceberg table, Tableflow suspends the table until someone intervenes. Schema Registry compatibility settings decide which changes producers can register in the first place.

## Decision

Every topic published through Tableflow uses `FULL` compatibility in Schema Registry. New topics may use `FULL_TRANSITIVE`.

## Reasons

- `FULL` means each new schema is both backward and forward compatible with the previous one: producers can add optional fields with defaults and remove optional fields, which Iceberg schema evolution can follow.
- Breaking changes (renaming fields, changing types incompatibly, adding required fields) are rejected at registration time, before they can suspend a table.
- `FULL_TRANSITIVE` checks against every earlier version, not only the last one. It is stricter and is best set from a topic's first schema, because an existing topic with an uncontrolled history may already fail the check.

## Rules for product teams

1. Add new fields as optional with a default.
2. Deprecate fields instead of removing them where consumers depend on them.
3. For a genuinely breaking change, publish a new major-version topic (for example `orders.events.v2`). It becomes a new table; republish recent history onto it so consumers can switch over.

## Consequences

- Moving an existing topic from `NONE` to `FULL` is safe at any time; it only constrains future registrations.
- Recovery steps for a suspended table are in [suspended-table-recovery.md](../runbooks/suspended-table-recovery.md).

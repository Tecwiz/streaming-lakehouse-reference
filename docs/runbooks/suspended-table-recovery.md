# Recovering a suspended Tableflow table

## Symptoms

- Tableflow shows the topic as **Suspended** (error mode `SUSPEND`).
- The dbt source freshness check warns, then errors, because no new rows are arriving in `LANDING`.
- Producers keep writing to Kafka; nothing is lost from the topic while the table is suspended, within the topic's retention period.

## Usual cause

A record Tableflow cannot write to the Iceberg table, most often a schema registered without the compatibility rules in [ADR 0004](../adr/0004-full-schema-compatibility.md), or a record that does not match its schema.

## Steps

1. **Find the cause.** Open the topic's Tableflow page and read the error. Note the schema version and offset involved.
2. **Stop the source of bad records.** Ask the producing team to stop deploying the change.
3. **Fix the schema.**
   - If a breaking schema version was registered, re-register the previous compatible schema as a new version so new records conform.
   - If the change was genuinely needed, publish it on a new major-version topic (`orders.events.v2`) and onboard that as a new product.
4. **Resume the table** from the Tableflow page or the Tableflow REST API.
5. **Check.** Row count in `LANDING` rises again, `dbt source freshness` passes, and the next `dbt build` is green.

## Things not to do

- Do not switch Tableflow off and on to "reset" it. That rematerialises the table from the start of the topic.
- Do not write to the landing table from Snowflake or any other engine. Tableflow is the only writer.

## Prevention

- Keep `FULL` compatibility on every published subject.
- Add a CI check in producer repositories that tests new schemas against the registry before merge.

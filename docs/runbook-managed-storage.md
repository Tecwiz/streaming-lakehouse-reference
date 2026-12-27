# Runbook: Kafka to Iceberg on Confluent-managed storage, read with DuckDB

This runbook proves the streaming half of the pattern without an AWS account. Tableflow writes the Iceberg table to storage that Confluent runs, DuckDB on the Mac reads it through Tableflow's Iceberg REST catalog, and the same dbt models build staging and marts on DuckDB. Why this route exists, and what it does not prove, is in [ADR 0009](adr/0009-prove-streaming-on-confluent-managed-storage.md).

It continues [runbook-real-account.md](runbook-real-account.md): Stages 0 to 2 there (tools, sign-up, Snowflake and the gateway's live tests) come first. The Snowflake read of the streaming table is not part of this runbook, because Snowflake cannot read Confluent-managed storage.

Status: **untested**. The Terraform, dbt models and verify script are tested offline (the dbt project builds on DuckDB in CI against a fake Tableflow table), but the runbook has not yet been run against Confluent Cloud.

## How it works

- Each stage is one block. Run a stage with this one line in macOS Terminal, changing the number:

  ~~~text
  S=3; awk -v s="## Stage $S:" 'index($0,s)==1{f=1;next} /^## /{f=0} f&&/^```bash/{c=1;next} f&&c&&/^```/{c=0} f&&c' ~/Documents/Brand-Portfolio/item1-managed-runbook.md > /tmp/item1-stage.sh && zsh /tmp/item1-stage.sh
  ~~~

- Every check prints `PASS` or `FAIL` and goes into the same log as Stages 0 to 2 (`~/Documents/Brand-Portfolio/test-logs/item1-real-account-<date>.log`).
- Every stage is safe to run again.
- You sign in to Confluent yourself. API keys go straight into `~/.lakehouse-trial/secrets.env` and are never shown or logged.
- Stages 4 and 7 show a Terraform plan and stop. Read it, then type `yes`.

| Stage | What | Needs | Time |
|---|---|---|---|
| 3 | Confluent environment, cluster, topic, schema, API keys, sample events | Confluent | 25 min |
| 4 | Tableflow on Confluent-managed storage (Terraform) | Confluent | 15 min |
| 5 | DuckDB reads the Iceberg table, dbt build, verify | Confluent | 15 min |
| 6 | Schema compatibility checks (nothing is registered) | Confluent | 5 min |
| 7 | Tear down | Confluent, Snowflake | 10 min |

About 1 hour 15 minutes, most of it waiting for the cluster and for Tableflow.

## Before you start: stay inside the free trial

| Service | Trial | Do not |
|---|---|---|
| Confluent Cloud | USD 400 credit for the first 30 days. No payment method needed to start. Suspended when credit or time runs out. | Do not add a payment method or claim a promo code. Teardown deletes the cluster the same day. |
| Snowflake | Already running from Stage 1. Not used here except in teardown. | Do not add a card. |
| AWS | Not used. | Do not activate advanced features on the AWS account. |

---

## Stage 3: Confluent environment, cluster, topic, schema, API keys and sample events

`confluent login` opens the browser or asks for your Confluent email and password.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 3 (managed storage): Confluent"
confluent login                                                          # you sign in; nothing is saved to disk by this runbook
v=$(confluent environment list -o json | jq -r '.[] | select(.name=="lakehouse-dev") | .id' | head -1)
[ -n "$v" ] || v=$(confluent environment create lakehouse-dev --governance-package essentials -o json | jq -r .id)   # environment with Schema Registry (Essentials)
setting CONFLUENT_ENV "$v"; confluent environment use "$CONFLUENT_ENV"
v=$(confluent kafka cluster list -o json | jq -r '.[] | select(.name=="lakehouse-dev") | .id' | head -1)
[ -n "$v" ] || v=$(confluent kafka cluster create lakehouse-dev --cloud aws --region eu-west-2 --type standard -o json | jq -r .id)   # Standard cluster in London (run by Confluent; no AWS account needed)
setting KAFKA_CLUSTER "$v"; confluent kafka cluster use "$KAFKA_CLUSTER"
for i in $(seq 1 45); do s=$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .status); [ "$s" = UP ] && break; echo "cluster: $s, waiting"; sleep 20; done   # wait up to 15 minutes
t "kafka cluster is UP" sh -c '[ "$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .status)" = UP ]'
setting BOOTSTRAP_SERVERS "$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .endpoint | sed 's#^SASL_SSL://##')"
t "topic orders.events.v1" confluent kafka topic create orders.events.v1 --partitions 1 --if-not-exists
for i in $(seq 1 20); do v=$(confluent schema-registry cluster describe -o json 2>/dev/null | jq -r .endpoint_url); [ -n "$v" ] && [ "$v" != null ] && break; echo "Schema Registry not ready, waiting"; sleep 15; done
setting SCHEMA_REGISTRY_URL "$v"; setting SR_CLUSTER "$(confluent schema-registry cluster describe -o json | jq -r .cluster)"
t "register the order event schema" confluent schema-registry schema create --subject orders.events.v1-value --schema "$REF/schemas/order_event.schema.json" --type json
t "subject compatibility FULL" confluent schema-registry subject update orders.events.v1-value --compatibility full
setting CONFLUENT_ORG "$(confluent organization describe -o json | jq -r .id)"   # organisation ID, part of the catalog address
setting TABLEFLOW_CATALOG_ENDPOINT "https://tableflow.eu-west-2.aws.confluent.cloud/iceberg/catalog/organizations/$CONFLUENT_ORG/environments/$CONFLUENT_ENV"
t "Tableflow catalog endpoint (compare with Tableflow > API access in the Console)" sh -c 'echo "$TABLEFLOW_CATALOG_ENDPOINT"; [ -n "$CONFLUENT_ORG" ] && [ "$CONFLUENT_ORG" != null ]'
# API keys: created once, stored in the secrets file, never printed.
newkey() { j=$(confluent api-key create --resource "$3" --description "lakehouse trial" -o json) && secret "$1" "$(printf '%s' "$j" | jq -r .api_key)" && secret "$2" "$(printf '%s' "$j" | jq -r .api_secret)" && echo "created key for $3"; }
[ -n "${CONFLUENT_CLOUD_API_KEY:-}" ] || newkey CONFLUENT_CLOUD_API_KEY CONFLUENT_CLOUD_API_SECRET cloud        # Terraform: Confluent provider
[ -n "${TABLEFLOW_API_KEY:-}" ] || newkey TABLEFLOW_API_KEY TABLEFLOW_API_SECRET tableflow                       # Terraform: Tableflow; DuckDB: catalog
[ -n "${KAFKA_API_KEY:-}" ] || { newkey KAFKA_API_KEY KAFKA_API_SECRET "$KAFKA_CLUSTER"; sleep 60; }             # producer; new keys take a minute to work
[ -n "${SR_API_KEY:-}" ] || newkey SR_API_KEY SR_API_SECRET "$SR_CLUSTER"                                       # producer's Schema Registry client
cd "$REF" && . .venv/bin/activate
t "produce 300 sample orders" python scripts/produce_sample_events.py --topic orders.events.v1 --orders 300
deactivate
grep '^FAIL' "$LOG" || echo "No failures so far."
```

If the producer fails with an authentication error, the new Kafka key is still spreading: run the stage again. It does not create a second environment, cluster or key.

## Stage 4: Tableflow on Confluent-managed storage

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 4 (managed storage): Tableflow"
confluent login                                                          # Confluent CLI sessions last about an hour; sign in again
export CONFLUENT_CLOUD_API_KEY CONFLUENT_CLOUD_API_SECRET TABLEFLOW_API_KEY TABLEFLOW_API_SECRET   # Terraform reads these; not logged
jq -n --arg env "$CONFLUENT_ENV" --arg cl "$KAFKA_CLUSTER" '{confluent_environment_id:$env, kafka_cluster_id:$cl}' > "$REF/terraform/environments/trial-managed/trial.auto.tfvars.json"   # ignored by git
t "terraform init" tfmanaged init -input=false
t "terraform plan" tfmanaged plan -input=false -out managed.tfplan        # expect 1 to add: the Tableflow topic on managed storage
printf 'Read the plan above. Type yes to apply it: '; read -r ok
if [ "$ok" = yes ]; then t "terraform apply" tfmanaged apply -input=false managed.tfplan; else note "apply skipped"; fi
for i in $(seq 1 30); do p=$(confluent tableflow topic describe orders.events.v1 --cluster "$KAFKA_CLUSTER" -o json | jq -r .phase); echo "Tableflow: $p"; [ "$p" = RUNNING ] && break; sleep 30; done   # wait up to 15 minutes
t "Tableflow topic is RUNNING on managed storage" sh -c 'confluent tableflow topic describe orders.events.v1 --cluster "$KAFKA_CLUSTER" -o json | tee /dev/stderr | jq -e ".phase == \"RUNNING\"" >/dev/null'
grep '^FAIL' "$LOG" || echo "No failures so far."
```

## Stage 5: DuckDB reads the Iceberg table, dbt build and verify

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 5 (managed storage): DuckDB, dbt and verify"
cd "$REF" && . .venv/bin/activate
t "install DuckDB and dbt-duckdb" pip install -q "duckdb>=1.4" "dbt-duckdb>=1.9"
export TABLEFLOW_API_KEY TABLEFLOW_API_SECRET TABLEFLOW_CATALOG_ENDPOINT KAFKA_CLUSTER   # the verify script reads these; not logged
export LAKEHOUSE_DUCKDB_PATH="$TRIAL_HOME/lakehouse.duckdb"                # local DuckDB file for the snapshot and dbt
grep -q '^    duckdb:' "$TRIAL_HOME/dbt/profiles.yml" || cp dbt/profiles.yml.example "$TRIAL_HOME/dbt/profiles.yml"   # profile with the duckdb target
t "Tableflow wrote every produced event (read through the Iceberg REST catalog)" python scripts/verify_duckdb.py wait --expected "$TRIAL_HOME/expected.json" --minutes 20
t "Iceberg table columns (payload plus Kafka metadata)" python scripts/verify_duckdb.py columns
t "snapshot the Iceberg table into DuckDB" python scripts/verify_duckdb.py snapshot
t "dbt build on DuckDB (staging, marts, 16 tests)" dbt build --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt" --target duckdb
t "verify against expected counts" python scripts/verify_duckdb.py verify --expected "$TRIAL_HOME/expected.json"
deactivate
grep -c '^PASS' "$LOG"; grep '^FAIL' "$LOG" || echo "No failures. Send the log."
```

If `dbt build` fails on a column name, the "Iceberg table columns" output shows the real Kafka metadata column names. Send the log and the dbt vars will be fixed.

If a DuckDB step fails with `401 Unauthorized` after a long wait, Confluent's guide says the catalog session expires after about half an hour: run Stage 5 again.

## Stage 6: schema compatibility checks (nothing is registered)

These ask Schema Registry whether two changes would be allowed under `FULL`. They change nothing.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 6 (managed storage): schema compatibility (validate only)"
confluent login
jq '.properties.gift_message = {"type": ["string", "null"], "default": null}' "$REF/schemas/order_event.schema.json" > "$TRIAL_HOME/add-optional.json"   # add an optional field
jq 'del(.properties.item_count) | .required -= ["item_count"]' "$REF/schemas/order_event.schema.json" > "$TRIAL_HOME/remove-required.json"   # remove a required field
t "validate: add an optional field" confluent schema-registry schema compatibility validate "$TRIAL_HOME/add-optional.json" --type json --subject orders.events.v1-value --version latest -o json
t "validate: remove a required field" confluent schema-registry schema compatibility validate "$TRIAL_HOME/remove-required.json" --type json --subject orders.events.v1-value --version latest -o json
```

Both lines print `is_compatible`. PASS only means the check ran; the result is a finding for ADR 0004.

## Stage 7: tear down

Run this the same day. It removes the Tableflow topic, deletes the Confluent API keys, cluster and environment, removes the gateway's Snowflake objects, then deletes local keys and settings. The log stays.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 7 (managed storage): teardown"
confluent login
export CONFLUENT_CLOUD_API_KEY CONFLUENT_CLOUD_API_SECRET TABLEFLOW_API_KEY TABLEFLOW_API_SECRET
t "terraform destroy plan" tfmanaged plan -destroy -input=false -out destroy.tfplan
printf 'Read the destroy plan above. Type yes to destroy: '; read -r ok
if [ "$ok" = yes ]; then t "terraform destroy" tfmanaged apply -input=false destroy.tfplan; else note "destroy skipped"; fi
cd "$GW" && . .venv/bin/activate && python -m lakehouse_gateway.snowflake_setup --config gateway.snowflake.yaml --teardown > "$TRIAL_HOME/gateway-teardown.sql" && deactivate
t "snowflake: drop gateway objects" snowc sql -c lakehouse-trial -f "$TRIAL_HOME/gateway-teardown.sql"
for k in "$CONFLUENT_CLOUD_API_KEY" "$TABLEFLOW_API_KEY" "$KAFKA_API_KEY" "$SR_API_KEY"; do [ -n "$k" ] && confluent api-key delete "$k" --force; done   # delete the four API keys
t "confluent: delete cluster" confluent kafka cluster delete "$KAFKA_CLUSTER" --force
t "confluent: delete environment" confluent environment delete "$CONFLUENT_ENV" --force
confluent logout
rm -f "$REF"/terraform/environments/trial-managed/*.tfplan "$REF"/terraform/environments/trial-managed/*.auto.tfvars.json   # plans and tfvars hold account details
note "Teardown done. Trials started $TRIAL_START. Log kept at $LOG"
rm -rf "$TRIAL_HOME"                                                     # keys, API keys, settings and the DuckDB file
```

The Snowflake trial account cannot be deleted from Snowsight. With no card on file it is suspended at the end of the trial and nothing is charged.

## Pages checked (December 2026)

- Confluent, [Query Tableflow tables with DuckDB](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/query-engines/query-with-duckdb.html): secret with `CLIENT_ID`, `CLIENT_SECRET`, `ENDPOINT` and `OAUTH2_SCOPE 'catalog'`, `ATTACH 'warehouse' ... (TYPE iceberg ...)`, tables at `<catalog>.<cluster ID>.<topic>`, a session can expire after about half an hour.
- Confluent, [Tableflow overview](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html): managed storage is readable only with credentials vended by the Tableflow Iceberg REST catalog; managed-storage topics do not sync to external catalogs.
- Confluent, [Integrate Tableflow with Snowflake Horizon Catalog](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/catalog-integration/integrate-with-snowflake-horizon-catalog.html): the catalog does not vend storage credentials to Snowflake, and Horizon Catalog cannot federate managed-storage topics.
- Confluent Terraform provider 2.97.0, `docs/resources/confluent_tableflow_topic.md`: `managed_storage {}` block, Tableflow API key from `TABLEFLOW_API_KEY` and `TABLEFLOW_API_SECRET`.
- Confluent CLI source on GitHub: `confluent organization describe` returns `id`; `confluent tableflow topic describe` returns `phase`.
- DuckDB, [Iceberg REST catalogs](https://duckdb.org/docs/1.4/core_extensions/iceberg/iceberg_rest_catalogs).
- dbt, [DuckDB setup](https://docs.getdbt.com/docs/core/connect-data-platform/duckdb-setup).

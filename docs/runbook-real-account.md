# Runbook: run the pattern against real accounts

This runbook takes the pattern from a tested design to a proven deployment, on a Mac, in one sitting. It also runs the live tests for the Snowflake backend of [lakehouse-agent-gateway](https://github.com/Tecwiz/lakehouse-agent-gateway), which uses the same Snowflake trial.

Status: **untested**. Every command has been checked against the official documentation listed at the end, and every script it calls has unit tests, but the runbook itself has not yet been run end to end. The first run is the test.

> **AWS accounts opened through AWS's new sign-up route cannot run Stages 4 and 5.** A policy AWS manages on those accounts refuses roles assumed from outside the account's organisation, which is how Tableflow and Snowflake reach the bucket. Use an account opened through "Sign up for AWS (advanced)", or activate advanced features (paid plan, cannot be undone). Without AWS, prove the streaming half with [runbook-managed-storage.md](runbook-managed-storage.md) instead. See [ADR 0009](adr/0009-prove-streaming-on-confluent-managed-storage.md).

## How it works

- Each stage is one block. Paste the whole block into macOS Terminal and wait for it to finish before the next one.
- Every check prints `PASS` or `FAIL` and is appended, with its output, to `~/Documents/Brand-Portfolio/test-logs/item1-real-account-<date>.log`. That log is the evidence.
- Every block is safe to run again. Re-running after a fix picks up where it failed.
- You sign in to each service yourself. No password, key or token is typed into a file in a repository or written to the log. API keys and private keys live in `~/.lakehouse-trial` (mode 700, outside iCloud), which the teardown stage deletes.
- Stages 4, 5 and 8 show a Terraform plan and stop. Read it, then type `yes` to apply. Anything else stops the block.

| Stage | What | Needs | Time |
|---|---|---|---|
| 0 | Install tools, run every offline check, make keys | Nothing | 20 min |
| 1 | Sign up and record account names | Browser | 20 min |
| 2 | Connect Snowflake, run the gateway's live tests | Snowflake | 20 min |
| 3 | Confluent environment, cluster, topic, schema, sample events | Confluent | 25 min |
| 4 | AWS sign-in, first Terraform plan and apply, wait for Tableflow | AWS, Confluent | 25 min |
| 5 | Snowflake external volume and catalog, second Terraform plan and apply | All three | 15 min |
| 6 | Landing table, dbt build, verify script | All three | 15 min |
| 7 | Schema compatibility checks (no changes made) | Confluent | 5 min |
| 8 | Tear down everything | All three | 20 min |

About 3 hours in total, most of it waiting for clusters and tables.

## Before you start: stay inside the free trials

| Service | Trial | Do not |
|---|---|---|
| Snowflake | 30 days or until the free balance is used. No payment details needed. The account is suspended at the end. | Do not add a card. Do not click upgrade. Choose **Enterprise** edition (masking needs it), cloud **AWS**, region **Europe (London)**. |
| Confluent Cloud | USD 400 credit for the first 30 days. No payment method needed to start. The organisation is suspended when credit or time runs out, and resources are deleted 30 days later. | Do not add a payment method or claim a promo code. Teardown deletes the cluster the same day anyway. |
| AWS | Free plan: USD 100 credit (up to USD 100 more for activities), six months. No charges on the free plan. | Do not upgrade to the paid plan. Do not join or create AWS Organizations, IAM Identity Center or Control Tower: AWS upgrades free accounts that do. Use region **eu-west-2**. |

Use a personal account for each service, never an employer's or a client's.

---

## Stage 0: install tools and run every offline check (no accounts needed)

First unzip the delivered folder so that `~/Documents/Brand-Portfolio/item1` holds `streaming-lakehouse-reference` and `lakehouse-agent-gateway`.

```bash
setopt interactivecomments 2>/dev/null || true   # zsh: allow the comments in this block
brew tap hashicorp/tap                            # HashiCorp's own Homebrew tap (Terraform is no longer in Homebrew core)
brew install hashicorp/tap/terraform confluentinc/tap/cli snowflake-cli awscli jq python@3.12   # the CLIs this runbook uses
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"   # paths, log file and helpers
note "Stage 0: tools and offline checks"
t "tool versions" sh -c 'terraform version | head -1; confluent version | head -2; snow --version; aws --version; python3.12 --version'
t "AWS CLI is 2.32 or later (needed for aws login)" sh -c 'aws --version | grep -Eq "aws-cli/2\.(3[2-9]|[4-9][0-9])\."'
cd "$REF" && { [ -d .venv ] || python3.12 -m venv .venv; } && . .venv/bin/activate   # Python environment for the reference repo
t "reference: install Python packages" pip install -q -r requirements-dev.txt "confluent-kafka[json,schemaregistry]" snowflake-connector-python
t "reference: ruff" ruff check scripts tests
t "reference: ruff format" ruff format --check scripts tests
t "reference: unit tests" pytest -q tests
t "reference: terraform fmt" terraform fmt -check -recursive terraform
t "reference: terraform validate" sh -c 'terraform -chdir=terraform/environments/dev init -backend=false -input=false >/dev/null && terraform -chdir=terraform/environments/dev validate'
mkdir -p "$TRIAL_HOME/dbt" && cp dbt/profiles.yml.example "$TRIAL_HOME/dbt/profiles.yml"   # dbt profile for this run only; ~/.dbt is not touched
t "reference: dbt parse" sh -c 'cd dbt && SNOWFLAKE_ACCOUNT=x SNOWFLAKE_USER=x SNOWFLAKE_PRIVATE_KEY_PATH=/dev/null dbt parse --profiles-dir "$TRIAL_HOME/dbt"'
python scripts/produce_sample_events.py --summary --orders 300 > "$TRIAL_HOME/expected.json"   # counts the verify step expects
t "expected counts" cat "$TRIAL_HOME/expected.json"
deactivate
cd "$GW" && { [ -d .venv ] || python3.12 -m venv .venv; } && . .venv/bin/activate   # Python environment for the gateway
t "gateway: install" pip install -q -e ".[dev,snowflake]"
t "gateway: ruff" ruff check .
t "gateway: ruff format" ruff format --check .
t "gateway: unit tests" pytest -q
t "gateway: evals on DuckDB" python evals/run_evals.py --answers gold
deactivate
# Key pairs for Snowflake: one for you (Snowflake CLI, dbt, verify), one for the gateway's service user.
for k in kev gateway; do [ -f "$KEYS/$k.p8" ] || openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -inform PEM -out "$KEYS/$k.p8" -nocrypt; openssl rsa -in "$KEYS/$k.p8" -pubout -out "$KEYS/$k.pub" 2>/dev/null; chmod 600 "$KEYS/$k.p8"; done
t "key pairs exist" ls -l "$KEYS"
grep -c '^PASS' "$LOG"; grep '^FAIL' "$LOG" || echo "No failures so far."
```

If anything fails here, stop and send the log. Do not sign up for anything yet.

## Stage 1: sign up (browser) and record the account names

1. **Snowflake**: sign up for a trial. Choose **Enterprise**, **AWS**, **Europe (London)**. Do not add a card. In Snowsight, open your account menu and copy the **account identifier** (`ORGNAME-ACCOUNTNAME`) and your **user name**.
2. **Confluent Cloud**: sign up. Skip any payment step.
3. **AWS**: create a new account and choose the **Free plan**. Turn on MFA for the root user when it offers.

Then run this block. It asks for the two Snowflake values and remembers them on this Mac only.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
printf 'Snowflake account identifier (ORGNAME-ACCOUNTNAME): '; read -r v; setting SNOWFLAKE_ACCOUNT "$v"   # used by Snowflake CLI, dbt and the verify script
printf 'Snowflake user name: '; read -r v; setting SNOWFLAKE_USER "$v"
setting TRIAL_START "$(date +%F)"                                       # to work out trial end dates later
note "Stage 1: signed up on $TRIAL_START. Snowflake and Confluent trials end 30 days later at the latest."
```

## Stage 2: connect Snowflake and run the gateway's live tests

The first command copies an `ALTER USER` statement with your public key. Paste it into a Snowsight worksheet, run it there, then come back and press Return.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 2: Snowflake connection and gateway live tests"
printf "ALTER USER %s SET RSA_PUBLIC_KEY='%s';\n" "$SNOWFLAKE_USER" "$(grep -v -- '-----' "$KEYS/kev.pub" | tr -d '\n')" | pbcopy   # copy the statement (public key only)
printf 'Paste into a Snowsight worksheet, run it, then press Return here: '; read -r _
touch "$TRIAL_HOME/snow-config.toml" && chmod 600 "$TRIAL_HOME/snow-config.toml"   # Snowflake CLI config for this run only
snowc connection list | grep -q lakehouse-trial || snowc connection add --connection-name lakehouse-trial --account "$SNOWFLAKE_ACCOUNT" --user "$SNOWFLAKE_USER" --authenticator SNOWFLAKE_JWT --private-key-file "$KEYS/kev.p8" --role ACCOUNTADMIN --no-interactive
t "snowflake: key-pair connection works" snowc connection test -c lakehouse-trial
t "snowflake: account and region" snowc sql -c lakehouse-trial -q "SELECT CURRENT_ACCOUNT(), CURRENT_REGION(), CURRENT_ROLE()"
cd "$GW" && . .venv/bin/activate
t "gateway: package importable (reinstalls if the folder moved)" sh -c 'python -c "import lakehouse_gateway" 2>/dev/null || pip install -q -e ".[dev,snowflake]"; python -c "import lakehouse_gateway; print(lakehouse_gateway.__file__)"'
t "gateway: set-up SQL generated" sh -c 'python -m lakehouse_gateway.snowflake_setup --config gateway.snowflake.yaml > "$TRIAL_HOME/gateway-setup.sql" && test -s "$TRIAL_HOME/gateway-setup.sql" && wc -c < "$TRIAL_HOME/gateway-setup.sql"'   # roles, warehouse, sample data, masking policies, service user
t "gateway: Snowflake set-up" snowc sql -c lakehouse-trial --enable-templating STANDARD -f "$TRIAL_HOME/gateway-setup.sql" -D "admin_user=$SNOWFLAKE_USER" -D "gateway_public_key=$(grep -v -- '-----' "$KEYS/gateway.pub" | tr -d '\n')"
export GATEWAY_SNOWFLAKE_USER=GATEWAY_AGENT GATEWAY_SNOWFLAKE_PRIVATE_KEY_PATH="$KEYS/gateway.p8" GATEWAY_LIVE_SNOWFLAKE=1   # the gateway connects as its own service user
t "gateway: live tests on Snowflake" pytest -v tests/live
t "gateway: evals on Snowflake" python evals/run_evals.py --answers gold --config gateway.snowflake.yaml
deactivate
grep '^FAIL' "$LOG" || echo "No failures so far."
```

The region should be `AWS_EU_WEST_2`. If the gateway set-up fails on `CREATE MASKING POLICY`, the account is not Enterprise edition: send the log.

## Stage 3: Confluent environment, cluster, topic, schema and sample events

`confluent login` asks for your Confluent email and password (or opens the browser). The API keys it creates go straight into `~/.lakehouse-trial/secrets.env` and are never shown.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 3: Confluent"
confluent login                                                          # you sign in; nothing is saved to disk by this runbook
v=$(confluent environment list -o json | jq -r '.[] | select(.name=="lakehouse-dev") | .id' | head -1)
[ -n "$v" ] || v=$(confluent environment create lakehouse-dev --governance-package essentials -o json | jq -r .id)   # environment with Schema Registry (Essentials)
setting CONFLUENT_ENV "$v"; confluent environment use "$CONFLUENT_ENV"
v=$(confluent kafka cluster list -o json | jq -r '.[] | select(.name=="lakehouse-dev") | .id' | head -1)
[ -n "$v" ] || v=$(confluent kafka cluster create lakehouse-dev --cloud aws --region eu-west-2 --type standard -o json | jq -r .id)   # Standard cluster in London
setting KAFKA_CLUSTER "$v"; confluent kafka cluster use "$KAFKA_CLUSTER"
for i in $(seq 1 45); do s=$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .status); [ "$s" = UP ] && break; echo "cluster: $s, waiting"; sleep 20; done   # wait up to 15 minutes
t "kafka cluster is UP" sh -c '[ "$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .status)" = UP ]'
setting BOOTSTRAP_SERVERS "$(confluent kafka cluster describe "$KAFKA_CLUSTER" -o json | jq -r .endpoint | sed 's#^SASL_SSL://##')"
t "topic orders.events.v1" confluent kafka topic create orders.events.v1 --partitions 1 --if-not-exists
for i in $(seq 1 20); do v=$(confluent schema-registry cluster describe -o json 2>/dev/null | jq -r .endpoint_url); [ -n "$v" ] && [ "$v" != null ] && break; echo "Schema Registry not ready, waiting"; sleep 15; done
setting SCHEMA_REGISTRY_URL "$v"; setting SR_CLUSTER "$(confluent schema-registry cluster describe -o json | jq -r .cluster)"
t "register the order event schema" confluent schema-registry schema create --subject orders.events.v1-value --schema "$REF/schemas/order_event.schema.json" --type json
t "subject compatibility FULL" confluent schema-registry subject update orders.events.v1-value --compatibility full
# API keys: created once, stored in the secrets file, never printed.
newkey() { j=$(confluent api-key create --resource "$3" --description "lakehouse trial" -o json) && secret "$1" "$(printf '%s' "$j" | jq -r .api_key)" && secret "$2" "$(printf '%s' "$j" | jq -r .api_secret)" && echo "created key for $3"; }
[ -n "${CONFLUENT_CLOUD_API_KEY:-}" ] || newkey CONFLUENT_CLOUD_API_KEY CONFLUENT_CLOUD_API_SECRET cloud        # Terraform: provider and catalog integrations
[ -n "${TABLEFLOW_API_KEY:-}" ] || newkey TABLEFLOW_API_KEY TABLEFLOW_API_SECRET tableflow                       # Terraform: Tableflow
[ -n "${KAFKA_API_KEY:-}" ] || { newkey KAFKA_API_KEY KAFKA_API_SECRET "$KAFKA_CLUSTER"; sleep 60; }             # producer; new keys take a minute to work
[ -n "${SR_API_KEY:-}" ] || newkey SR_API_KEY SR_API_SECRET "$SR_CLUSTER"                                       # producer's Schema Registry client
cd "$REF" && . .venv/bin/activate
t "produce 300 sample orders" python scripts/produce_sample_events.py --topic orders.events.v1 --orders 300
deactivate
grep '^FAIL' "$LOG" || echo "No failures so far."
```

Producing again later is safe: the verify step expects whole copies in landing and the same counts after de-duplication.

## Stage 4: AWS sign-in, first Terraform plan and apply

`aws login` opens the browser. Sign in with the account you created in Stage 1.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 4: AWS and first Terraform apply"
confluent login                                                          # Confluent CLI sessions last about an hour; sign in again
aws login --profile lakehouse-trial                                      # browser sign-in; this profile is used for nothing else
aws configure set region eu-west-2 --profile lakehouse-trial
aws_env                                                                  # session into environment variables for Terraform (not logged)
t "AWS session works" sh -c 'aws sts get-caller-identity --profile lakehouse-trial >/dev/null && echo signed in'
jq -n --arg env "$CONFLUENT_ENV" --arg cl "$KAFKA_CLUSTER" '{aws_region:"eu-west-2", confluent_environment_id:$env, kafka_cluster_id:$cl, force_destroy_bucket:true}' > "$REF/terraform/environments/dev/sandbox.auto.tfvars.json"   # ignored by git
t "terraform init" tfdev init -input=false
t "terraform plan (first)" tfdev plan -input=false -out plan-1.tfplan     # expect 13 to add: KMS key and alias, bucket and 4 settings, Glue database, Confluent and IAM pieces, Tableflow topic
printf 'Read the plan above. Type yes to apply it: '; read -r ok
[ "$ok" = yes ] && t "terraform apply (first)" tfdev apply -input=false plan-1.tfplan
for i in $(seq 1 30); do p=$(confluent tableflow topic describe orders.events.v1 --cluster "$KAFKA_CLUSTER" -o json | jq -r .phase); echo "Tableflow: $p"; [ "$p" = RUNNING ] && break; sleep 30; done   # wait up to 15 minutes
t "Tableflow topic" confluent tableflow topic describe orders.events.v1 --cluster "$KAFKA_CLUSTER"
for i in $(seq 1 20); do v=$(aws glue get-tables --profile lakehouse-trial --database-name lakehouse_dev --query 'TableList[0].Name' --output text 2>/dev/null); [ -n "$v" ] && [ "$v" != None ] && break; echo "No Glue table yet, waiting"; sleep 30; done
setting GLUE_TABLE "$v"
t "Glue table name (Tableflow decides it)" sh -c 'echo "$GLUE_TABLE"; [ -n "$GLUE_TABLE" ] && [ "$GLUE_TABLE" != None ]'
grep '^FAIL' "$LOG" || echo "No failures so far."
```

If the Tableflow topic creation fails with an error about assuming the role, IAM may not have caught up. Run the block again: Terraform will create what is left.

## Stage 5: Snowflake external volume and catalog, second Terraform plan and apply

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 5: Snowflake integrations and second Terraform apply"
aws_env
out() { tfdev output -raw "$1"; }                                        # read a Terraform output
cd "$REF"
t "snowflake 01 roles and warehouse" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/01_roles_and_warehouse.sql -D "admin_user=$SNOWFLAKE_USER"
t "snowflake 02 external volume" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/02_external_volume.sql -D "bucket_name=$(out bucket_name)" -D "snowflake_read_role_arn=$(out snowflake_read_role_arn)" -D "kms_key_arn=$(out kms_key_arn)"
t "snowflake 03 catalog integration" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/03_catalog_integration.sql -D "glue_database_name=$(out glue_database_name)" -D "snowflake_read_role_arn=$(out snowflake_read_role_arn)" -D "aws_account_id=$(out aws_account_id)" -D "aws_region=$(out aws_region)"
snowc sql -c lakehouse-trial -q "DESC EXTERNAL VOLUME LAKEHOUSE_ICEBERG_VOL" --format json > "$TRIAL_HOME/volume.json"          # Snowflake's IAM user and external ID
snowc sql -c lakehouse-trial -q "DESC CATALOG INTEGRATION LAKEHOUSE_GLUE_CATALOG" --format json > "$TRIAL_HOME/catalog.json"
. .venv/bin/activate
t "trust values into Terraform" python scripts/snowflake_trust_tfvars.py --volume "$TRIAL_HOME/volume.json" --catalog "$TRIAL_HOME/catalog.json" --out terraform/environments/dev/snowflake.auto.tfvars.json
deactivate
t "terraform plan (second)" tfdev plan -input=false -out plan-2.tfplan     # expect 2 to add: the Snowflake read-only role and its policy
printf 'Read the plan above. Type yes to apply it: '; read -r ok
[ "$ok" = yes ] && t "terraform apply (second)" tfdev apply -input=false plan-2.tfplan
sleep 30                                                                 # let IAM catch up before Snowflake uses the role
t "snowflake can reach S3 through the role" snowc sql -c lakehouse-trial -q "SELECT SYSTEM\$VERIFY_EXTERNAL_VOLUME('LAKEHOUSE_ICEBERG_VOL')"
grep '^FAIL' "$LOG" || echo "No failures so far."
```

`SYSTEM$VERIFY_EXTERNAL_VOLUME` tries a write test by default. With `ALLOW_WRITES = FALSE` it may report the write as skipped or failed while the read succeeds. Read its JSON result in the log rather than trusting PASS alone.

## Stage 6: landing table, dbt build and the verify script

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 6: landing, dbt and verify"
cd "$REF" && . .venv/bin/activate
export SNOWFLAKE_PRIVATE_KEY_PATH="$KEYS/kev.p8"                         # dbt and the verify script use your key
t "snowflake 04 landing table" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/04_landing_tables.sql -D "catalog_table_name=$GLUE_TABLE"
t "snowflake 05 grants and masking policy" snowc sql -c lakehouse-trial -f snowflake/05_grants_and_policies.sql
t "landing metadata column names" snowc sql -c lakehouse-trial -q "DESC ICEBERG TABLE LAKEHOUSE.LANDING.ORDERS_EVENTS_V1"
t "dbt debug" dbt debug --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt"
t "dbt build" dbt build --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt"
t "dbt source freshness" dbt source freshness --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt"
t "verify against expected counts and rules" python scripts/verify_snowflake.py --expected "$TRIAL_HOME/expected.json"
deactivate
grep -c '^PASS' "$LOG"; grep '^FAIL' "$LOG" || echo "No failures. Send the log."
```

If `dbt build` fails on a column name, the `DESC ICEBERG TABLE` output above shows the real metadata column names. Send the log and the dbt vars will be fixed.

## Stage 7: schema compatibility checks (nothing is registered)

These ask Schema Registry whether two changes would be allowed under `FULL`. They change nothing. The results go into ADR 0004.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 7: schema compatibility (validate only)"
jq '.properties.gift_message = {"type": ["string", "null"], "default": null}' "$REF/schemas/order_event.schema.json" > "$TRIAL_HOME/add-optional.json"   # add an optional field
jq 'del(.properties.item_count) | .required -= ["item_count"]' "$REF/schemas/order_event.schema.json" > "$TRIAL_HOME/remove-required.json"   # remove a required field
t "validate: add an optional field" confluent schema-registry schema compatibility validate "$TRIAL_HOME/add-optional.json" --type json --subject orders.events.v1-value --version latest -o json
t "validate: remove a required field" confluent schema-registry schema compatibility validate "$TRIAL_HOME/remove-required.json" --type json --subject orders.events.v1-value --version latest -o json
```

Both lines print `is_compatible`. PASS here only means the check ran. The schema is closed (`additionalProperties: false`), so Schema Registry may reject even the optional field under `FULL`. Either way, the result is a finding for ADR 0004.

## Stage 8: tear down everything

Run this the same day. It drops the Snowflake objects, shows a Terraform destroy plan and waits for `yes`, deletes the Confluent cluster, environment and API keys, then removes local keys and settings. The log stays.

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 8: teardown"
confluent login                                                          # sign in again for the deletes
aws_env
t "snowflake: drop pattern objects" snowc sql -c lakehouse-trial -q "DROP DATABASE IF EXISTS LAKEHOUSE; DROP CATALOG INTEGRATION IF EXISTS LAKEHOUSE_GLUE_CATALOG; DROP EXTERNAL VOLUME IF EXISTS LAKEHOUSE_ICEBERG_VOL; DROP WAREHOUSE IF EXISTS LAKEHOUSE_WH; DROP ROLE IF EXISTS LAKEHOUSE_READER; DROP ROLE IF EXISTS LAKEHOUSE_TRANSFORMER; DROP ROLE IF EXISTS LAKEHOUSE_ADMIN"
cd "$GW" && . .venv/bin/activate && python -m lakehouse_gateway.snowflake_setup --config gateway.snowflake.yaml --teardown > "$TRIAL_HOME/gateway-teardown.sql" && deactivate
t "snowflake: drop gateway objects" snowc sql -c lakehouse-trial -f "$TRIAL_HOME/gateway-teardown.sql"
t "terraform destroy plan" tfdev plan -destroy -input=false -out destroy.tfplan
printf 'Read the destroy plan above. Type yes to destroy: '; read -r ok
[ "$ok" = yes ] && t "terraform destroy" tfdev apply -input=false destroy.tfplan
t "AWS: nothing tagged for this project is left (KMS key shows as pending deletion)" aws resourcegroupstaggingapi get-resources --profile lakehouse-trial --tag-filters Key=project,Values=streaming-lakehouse-reference --query 'ResourceTagMappingList[].ResourceARN' --output text
for k in "$CONFLUENT_CLOUD_API_KEY" "$TABLEFLOW_API_KEY" "$KAFKA_API_KEY" "$SR_API_KEY"; do [ -n "$k" ] && confluent api-key delete "$k" --force; done   # delete the four API keys
t "confluent: delete cluster" confluent kafka cluster delete "$KAFKA_CLUSTER" --force
t "confluent: delete environment" confluent environment delete "$CONFLUENT_ENV" --force
aws logout --profile lakehouse-trial; confluent logout
rm -f "$REF"/terraform/environments/dev/*.tfplan "$REF"/terraform/environments/dev/*.auto.tfvars.json   # plans and tfvars hold account details
note "Teardown done. Trials started $TRIAL_START. Log kept at $LOG"
rm -rf "$TRIAL_HOME"                                                     # keys, API keys and settings
```

The Snowflake trial account itself cannot be deleted from Snowsight. With no card on file it is suspended at the end of the trial and nothing is charged. Check the AWS Billing console the next morning: it should show no running resources. The KMS key stays in "pending deletion" for 30 days, which the free plan credit covers.

## If something fails

Send the log file. Do not edit the scripts on the Mac: fixes go into the repositories so the next run is clean. Common first-run issues and where they are recorded:

| Symptom | Likely cause | Where to look |
|---|---|---|
| dbt fails on `$$partition` or similar | Tableflow metadata column names differ | `DESC ICEBERG TABLE` output, dbt vars in `dbt/dbt_project.yml` |
| 04 fails: table not found | Glue table name differs from the topic name | `GLUE_TABLE` in the log |
| Tableflow suspended | A record or schema Tableflow cannot write, for example the nullable `channel` field | Tableflow error in the log, [suspended-table recovery](runbooks/suspended-table-recovery.md) |
| Snowflake cannot assume the role | Trust values not applied yet, or IAM delay | Stage 5 log, `snowflake.auto.tfvars.json` |

## Pages checked (December 2026)

- Snowflake: [Trial accounts](https://docs.snowflake.com/en/user-guide/admin-trial-account), [Installing Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/installation/installation), [snow connection add](https://docs.snowflake.com/en/developer-guide/snowflake-cli/command-reference/connection-commands/add-connection), [Executing SQL statements](https://docs.snowflake.com/en/developer-guide/snowflake-cli/sql/execute-sql), [Key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth), [Column-level security](https://docs.snowflake.com/en/user-guide/security-column-intro).
- Confluent: [Free trial](https://docs.confluent.io/cloud/current/get-started/free-trial.html), [Get started](https://www.confluent.io/get-started/), [Install Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html), [confluent login](https://docs.confluent.io/confluent-cli/current/command-reference/confluent_login.html), [confluent api-key create](https://docs.confluent.io/confluent-cli/current/command-reference/api-key/confluent_api-key_create.html), [confluent environment create](https://docs.confluent.io/confluent-cli/current/command-reference/environment/confluent_environment_create.html), [confluent kafka topic create](https://docs.confluent.io/confluent-cli/current/command-reference/kafka/topic/confluent_kafka_topic_create.html), [Tableflow with AWS Glue](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/catalog-integration/integrate-with-aws-glue-catalog.html), [Tableflow schemas](https://docs.confluent.io/cloud/current/topics/tableflow/concepts/tableflow-schemas.html). Flags and JSON field names for `schema-registry`, `kafka cluster` and `tableflow topic` commands were read from the Confluent CLI source on GitHub.
- AWS: [Free Tier plans](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html), [Free Tier FAQs](https://aws.amazon.com/free/faqs/), [aws login](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html) (CLI 2.32.0 or later; `aws configure export-credentials` for tools that do not read the login session yet).
- Terraform: [Install Terraform](https://developer.hashicorp.com/terraform/tutorials/aws-get-started/install-cli) (HashiCorp tap).

# Running the pattern end to end in a personal sandbox

Goal: prove the whole flow once, Kafka topic to a dbt mart in Snowflake, using free trials and a personal AWS account, then tear it all down the same day. Allow about half a day.

## Before you start

| Item | Notes |
|---|---|
| Confluent Cloud trial | New sign-ups get free credit for a limited period. Check the current offer on the sign-up page. |
| Snowflake trial | Choose **AWS** and the **same region** as your Kafka cluster and bucket, for example `eu-west-2` (London). Same region avoids data transfer charges. |
| Personal AWS account | Never use an employer or client account. |
| Laptop tools | Terraform 1.6+, Python 3.11+, `pip install -r requirements-dev.txt`, the AWS CLI, and the Confluent CLI (optional). |

**Protect yourself from surprise bills first.** In AWS, create a budget of 10 USD with an email alert at 50%. In Confluent and Snowflake, note the trial end date; both stop or ask for payment details when the credit runs out.

## Step 1: Confluent Cloud

1. Sign up and create an environment called `lakehouse-dev`.
2. Create a **Standard** Kafka cluster on **AWS** in your chosen region. Tableflow needs the cluster and the bucket in the same region.
3. Enable Stream Governance (Schema Registry) for the environment.
4. Create topic `orders.events.v1` with 1 partition.
5. Register `schemas/order_event.schema.json` as the value schema for subject `orders.events.v1-value`, then set that subject's compatibility to `FULL`.
6. Create API keys and export them in your terminal (never write them to a file in the repo):

```bash
export CONFLUENT_CLOUD_API_KEY=...      # Cloud resource management key
export CONFLUENT_CLOUD_API_SECRET=...
export TABLEFLOW_API_KEY=...            # Tableflow key
export TABLEFLOW_API_SECRET=...
export BOOTSTRAP_SERVERS=...            # from the cluster settings
export KAFKA_API_KEY=...                # cluster key
export KAFKA_API_SECRET=...
export SCHEMA_REGISTRY_URL=...
export SR_API_KEY=...
export SR_API_SECRET=...
```

7. Send sample data and check it arrives in the topic's message view:

```bash
python scripts/produce_sample_events.py --topic orders.events.v1 --orders 300
```

## Step 2: AWS with Terraform (first apply)

```bash
aws sts get-caller-identity              # confirm this is your personal account
cd terraform/environments/dev
cp terraform.tfvars.example terraform.tfvars   # fill in region, env-..., lkc-...
terraform init
terraform plan -out plan.tfplan          # read it: bucket, KMS key, Glue database, roles, integrations, one Tableflow topic
terraform apply plan.tfplan
```

Then check in the Confluent console that Tableflow shows `orders.events.v1` as running, and in the AWS Glue console that the table appears in the `lakehouse_dev` database. The first files usually appear within minutes.

## Step 3: Snowflake

1. Sign in to Snowsight as the trial admin.
2. Run `snowflake/01_roles_and_warehouse.sql`.
3. Fill the placeholders in `02_external_volume.sql` from `terraform output`, run it, and copy `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` from the `DESC` result.
4. Fill and run `03_catalog_integration.sql`; copy `GLUE_AWS_IAM_USER_ARN` and `GLUE_AWS_EXTERNAL_ID`.

## Step 4: Terraform (second apply)

Add the Snowflake IAM user ARN and both external IDs to `terraform.tfvars`, then plan, read and apply again. This creates the read-only role Snowflake uses.

## Step 5: Landing tables and grants

Run `snowflake/04_landing_tables.sql` and `05_grants_and_policies.sql`. Expect a row count of roughly 900 (three events per order, a few cancelled, a few deliberate duplicates). Note the metadata column names shown by `DESC ICEBERG TABLE`.

## Step 6: dbt

```bash
cp dbt/profiles.yml.example ~/.dbt/profiles.yml
export SNOWFLAKE_ACCOUNT=...   SNOWFLAKE_USER=...
cd dbt
# if the metadata column names differ, update the kafka_* vars in dbt_project.yml
dbt debug
dbt build
dbt source freshness
```

Expect all models and tests to pass, with `fct_orders` holding one row per order.

## Step 7: Prove schema evolution (optional, about 20 minutes)

1. Register a new schema version that adds an optional field with a default. It should be accepted and appear as a new column.
2. Try registering a version that removes a required field. `FULL` compatibility should reject it.

## Step 8: Capture the evidence

Take screenshots of: Tableflow showing the table running, the Glue table, a Snowflake query on `LAKEHOUSE.MARTS.FCT_ORDERS`, and the `dbt build` summary. Add them to `docs/evidence/` and change the README status line to say the pattern has been run end to end, with the date.

## Step 9: Tear down the same day

Follow the teardown section of [setup-order.md](setup-order.md), then delete the Kafka cluster in Confluent and confirm the AWS bill shows no running resources the next morning.

# Streaming Lakehouse Reference: Kafka to Snowflake through Confluent Tableflow and Apache Iceberg

A reference pattern for publishing Kafka topics as Apache Iceberg tables that Snowflake reads in place, then modelling them with dbt. No copy jobs, no bespoke connectors per topic, and one short block of configuration per data product.

```
Kafka topic ──► Confluent Tableflow ──► Iceberg tables on Amazon S3 ──► AWS Glue Data Catalog
                                                                              │
                                     Snowflake (read-only landing layer) ◄────┘
                                              │
                                   dbt: staging ──► marts (Kimball)
```

> Status: reference design and code. It is written to be deployed into your own sandbox accounts. Run `terraform plan` and review it before applying anything. Nothing here is tied to any employer or client; all names are examples.

## Why this pattern

| Need | How the pattern meets it |
|---|---|
| Streaming data available for analytics without building pipelines per topic | Tableflow materialises each enabled topic as an Iceberg table automatically |
| One copy of the data | Snowflake reads the Iceberg files in place through an external volume |
| Producers own their data, consumers can't break it | Landing layer is read-only in Snowflake; Tableflow is the only writer |
| Self-service onboarding | A product team adds one entry to `products.yaml`; Terraform does the rest |
| Safe schema change | Schema Registry `FULL` compatibility on every published topic, with a recovery runbook for suspended tables |
| Governed access | Least-privilege IAM roles per integration, SSE-KMS encryption, Snowflake roles split by loading, transformation and read |

## Architecture

```mermaid
flowchart LR
  subgraph Confluent Cloud
    T[Kafka topics] --> TF[Tableflow]
    SR[Schema Registry<br/>FULL compatibility] -.-> TF
  end
  subgraph AWS
    S3[(S3 bucket<br/>SSE-KMS)]
    G[Glue Data Catalog<br/>one database per cluster]
  end
  subgraph Snowflake
    EV[External volume<br/>read-only] --> L[LANDING<br/>Iceberg tables]
    CI[Catalog integration<br/>AWS Glue] --> L
    L --> STG[STAGING<br/>dbt incremental]
    STG --> M[MARTS<br/>dbt dimensional]
  end
  TF -- writes Parquet + Iceberg metadata --> S3
  TF -- publishes table metadata --> G
  S3 --> EV
  G --> CI
```

## Azure variant

The same pattern on Azure, for teams whose Kafka clients and analytics already live there. Producers keep their Kafka client and point it at Event Hubs. Fabric Eventstream writes each event hub to a Delta table in a lakehouse, the lakehouse SQL endpoint keeps that landing table read-only, and dbt builds the same staging and marts in a Fabric Warehouse. Code is in [azure/](azure); the reasons are in ADR 0011 to 0013.

```mermaid
flowchart LR
  P[Kafka producer<br/>Entra ID token] -- Kafka protocol --> EH
  subgraph Azure
    EH[Event Hubs Standard<br/>topic orders.events.v1]
  end
  subgraph F["Microsoft Fabric"]
    ES[Eventstream] --> LH[(Lakehouse<br/>Delta table in OneLake)]
    LH --> SE[SQL analytics endpoint<br/>read-only landing]
    SE --> STG[Warehouse STAGING<br/>dbt]
    STG --> M[Warehouse MARTS<br/>dbt, email masked]
  end
  EH -- consumer group + listen-only key --> ES
```

| AWS path | Azure variant |
|---|---|
| Confluent Cloud Kafka | Event Hubs Kafka endpoint (Standard tier) |
| Tableflow, Iceberg on S3 | Fabric Eventstream, Delta in OneLake |
| Glue catalog, Snowflake external volume | Lakehouse SQL analytics endpoint (read-only) |
| Snowflake, dbt-snowflake | Fabric Warehouse, dbt-fabric |
| Schema Registry `FULL` | Producer validates every event; `FULL` checked on pull requests (ADR 0013) |
| Key pairs for tools (ADR 0007) | Entra ID through the Azure CLI; one listen-only key for Eventstream (ADR 0012) |
| Snowflake masking policy | Fabric dynamic data masking, `email()` |

Detailed decisions are in [docs/adr](docs/adr):

1. [Tableflow instead of a sink connector](docs/adr/0001-tableflow-over-sink-connector.md)
2. [AWS Glue as the shared Iceberg catalog](docs/adr/0002-glue-as-shared-catalog.md)
3. [Read-only landing layer, transformations in Snowflake](docs/adr/0003-read-only-landing-layer.md)
4. [FULL schema compatibility on published topics](docs/adr/0004-full-schema-compatibility.md)
5. [Manifest-driven onboarding](docs/adr/0005-manifest-driven-onboarding.md)
6. [How the Iceberg bucket is protected](docs/adr/0006-bucket-protection.md)
7. [Key-pair authentication for Snowflake CLI, dbt and the verify script](docs/adr/0007-key-pair-authentication-for-tools.md)
8. [Prove the pattern in a throwaway trial with scripted checks](docs/adr/0008-prove-the-pattern-in-a-throwaway-trial.md)
9. [Prove the streaming half on Confluent-managed storage, read with DuckDB](docs/adr/0009-prove-streaming-on-confluent-managed-storage.md)
10. [Prove the Snowflake half with a stand-in loader when Confluent is not available](docs/adr/0010-stand-in-loader-for-the-snowflake-half.md)
11. [Azure variant with Event Hubs, Fabric Eventstream, Lakehouse and Warehouse](docs/adr/0011-azure-variant-event-hubs-and-fabric.md)
12. [Entra ID sign-in everywhere, and one listen-only key for Eventstream](docs/adr/0012-entra-sign-in-and-one-listen-key.md)
13. [Keep the FULL schema contract on Azure without a FULL-compatible registry](docs/adr/0013-schema-contract-without-a-full-registry.md)

## Repository layout

| Path | What it contains |
|---|---|
| `terraform/modules/shared_environment` | One-off per environment: S3 bucket, KMS key, Glue database, IAM roles, Confluent provider and catalog integrations |
| `terraform/modules/tableflow_topic` | Switches Tableflow on for one topic |
| `terraform/environments/dev` | Wires the modules together and reads `products.yaml` |
| `terraform/environments/trial-managed` | Trial without AWS: Tableflow on Confluent-managed storage, same `products.yaml` |
| `snowflake/` | Ordered SQL: roles, external volume, catalog integration, databases, Iceberg tables, grants |
| `dbt/` | Sources with freshness checks, incremental staging that de-duplicates on key and offset, dimensional marts, tests. Runs on Snowflake or DuckDB |
| `scripts/produce_sample_events.py` | Generates realistic sample order events for a test topic, and the counts they should produce |
| `scripts/verify_snowflake.py` | Checks a live deployment against those counts and the governance rules |
| `scripts/load_landing_standin.py` | Stand-in for Tableflow when no Confluent account is available: loads the sample events as the only writer to landing |
| `scripts/verify_duckdb.py` | Reads the Tableflow table through its Iceberg REST catalog with DuckDB and checks the dbt results |
| `scripts/snowflake_trust_tfvars.py` | Passes Snowflake's IAM user and external IDs to the second Terraform apply |
| `azure/terraform` | Azure variant: resource group, Event Hubs namespace and event hub, Eventstream consumer group, listen-only policy, Data Sender role |
| `azure/dbt` | Azure variant's dbt project for Fabric Warehouse (T-SQL), with the email mask post-hook |
| `azure/scripts` | Producer for the Event Hubs Kafka endpoint (Entra ID sign-in, schema check before sending) and the Fabric verify script |
| `tests/` | Unit tests for the generator (including validation against the registered schema), the real-account scripts and the Azure scripts |
| `docs/runbooks` | Set-up order, suspended-table recovery, teardown |
| `docs/runbook-real-account.md` | Step-by-step run on trial accounts from a Mac, with logging and teardown |
| `docs/runbook-managed-storage.md` | The streaming half without AWS: Confluent-managed storage, DuckDB and dbt |
| `docs/runbook-snowflake-standin.md` | The Snowflake half without Confluent or AWS: roles, read-only landing, dbt, masking and verify |
| `docs/runbook-real-account-azure.md` | The same for the Azure variant, on an Azure free account and a Fabric trial |
| `.kiro/steering`, `CLAUDE.md` | Rules used when building this with agentic AI tools |

## Getting started

Prerequisites: a Confluent Cloud environment with a Kafka cluster in the same AWS region as your bucket, an AWS sandbox account, a Snowflake account (Enterprise Edition for the masking policy), Terraform 1.6+, Python 3.11+, dbt-snowflake 1.9+ and Snowflake CLI.

1. **Create the topic and sample data.** Create a topic such as `orders.events.v1` with a schema in Schema Registry, set its compatibility to `FULL`, then run `python scripts/produce_sample_events.py --help`.
2. **Deploy the shared environment.** Copy `terraform/environments/dev/terraform.tfvars.example` to `terraform.tfvars`, fill it in, then `terraform init && terraform plan`. Review the plan before `terraform apply`.
3. **Switch on a product.** Add an entry to `terraform/environments/dev/products.yaml` and run plan and apply again.
4. **Connect Snowflake.** Run the scripts in `snowflake/` in number order with `snow sql -f ... -D name=value` (or replace the placeholders in Snowsight). Two of them print values that go back into Terraform to complete the IAM trust; `scripts/snowflake_trust_tfvars.py` does that (see [docs/runbooks/setup-order.md](docs/runbooks/setup-order.md)).
5. **Model the data.** `cd dbt && dbt build`. The profile uses key-pair authentication ([ADR 0007](docs/adr/0007-key-pair-authentication-for-tools.md)).

Full order of operations, including the two IAM trust hand-offs, is in [docs/runbooks/setup-order.md](docs/runbooks/setup-order.md).

To run the whole flow in personal trial accounts, follow [docs/runbook-real-account.md](docs/runbook-real-account.md). For the Azure variant, follow [docs/runbook-real-account-azure.md](docs/runbook-real-account-azure.md).

## Quality checks

Every push runs these in GitHub Actions, and `make check` runs them locally (`pip install -r requirements-dev.txt`):

| Check | What it covers |
|---|---|
| `terraform fmt` and `terraform validate` | Terraform formatting and validity against the providers |
| Checkov | Security scan of the Terraform. Exceptions are recorded next to each resource and explained in ADR 0006 |
| `dbt parse` | dbt project structure, references and tests, with no warehouse connection |
| ruff and pytest | Python lint and unit tests, including a dbt build on DuckDB against a fake Tableflow table, and the Azure producer and verify scripts |
| `dbt parse` (Fabric) | The Azure variant's dbt project, with dbt-fabric and no warehouse connection |
| schema-guard | On pull requests: fails a change to `schemas/order_event.schema.json` that breaks `FULL` compatibility, and lists the Azure dbt models it affects (ADR 0013) |

None of these deploy anything.

## Status

| Part | Status |
|---|---|
| Terraform, dbt project, sample generator, verify and trust scripts | Tested offline in CI |
| Snowflake trial account: key-pair sign-in and the companion agent gateway | **Passed** 27 December 2026 ([lakehouse-agent-gateway](https://github.com/Tecwiz/lakehouse-agent-gateway): 13 of 13 live tests, 7 of 7 evaluation questions) |
| Snowflake half of the pattern (roles, read-only landing, dbt build and incremental run, masking, 11 verify checks) with a stand-in loader instead of Tableflow | **Passed** 28 December 2026 on a Snowflake trial account (Enterprise, AWS eu-west-2): dbt 19 of 19 on both runs, verify 11 of 11 ([runbook](docs/runbook-snowflake-standin.md), [ADR 0010](docs/adr/0010-stand-in-loader-for-the-snowflake-half.md)) |
| Kafka, Tableflow and Iceberg on Confluent-managed storage, read with DuckDB, dbt build and verify | **Untested.** Runbook ready: [docs/runbook-managed-storage.md](docs/runbook-managed-storage.md) |
| Your own S3 bucket, KMS, Glue, IAM trust and Snowflake reading the streaming table | **Untested.** AWS accounts opened through AWS's new sign-up route refuse outside roles, so this needs advanced features (paid plan) ([ADR 0009](docs/adr/0009-prove-streaming-on-confluent-managed-storage.md)) |
| Azure variant: Terraform, dbt project, producer and verify scripts | Tested offline: unit tests, ruff, dbt parse and Checkov here; `terraform validate` runs in CI and in Stage 0 of the runbook |
| Azure variant end to end: Event Hubs, Eventstream, Fabric Lakehouse and Warehouse | **Untested.** The runbook and scripts are ready: [docs/runbook-real-account-azure.md](docs/runbook-real-account-azure.md) |
| Azure variant: a read-only Fabric user sees masked email addresses | **Untested.** Needs a second Entra user; not part of the first run (ADR 0011) |

The real-account run checks itself: `scripts/verify_snowflake.py` compares landing, staging and marts with the counts the sample generator predicts, and proves that the reader role sees masked data and that nobody can write to the landing layer ([ADR 0008](docs/adr/0008-prove-the-pattern-in-a-throwaway-trial.md)). Until that run has passed, treat the pattern as a tested design rather than a proven deployment.

## Cost notes

Tableflow is charged per topic-hour plus data processed, Snowflake charges warehouse time for queries and dbt runs, and S3 charges storage and requests. Use a small test topic, an X-Small warehouse with auto-suspend, and the teardown runbook when you finish.

On Azure, an Event Hubs Standard namespace is charged per throughput unit per hour plus ingress events, and Fabric charges for capacity. The runbook uses one throughput unit with auto-inflate off, a free Fabric trial capacity, and tears everything down the same day.

## Licence

MIT. See [LICENSE](LICENSE).

Author: Kevin Brennan

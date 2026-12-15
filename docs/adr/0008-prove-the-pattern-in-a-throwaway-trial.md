# ADR 0008: Prove the pattern in a throwaway trial with scripted checks

Status: Accepted

## Context

Until now the pattern was a tested design: CI checks the Terraform, dbt project and Python, but nothing had run against live Confluent, AWS and Snowflake accounts. A claim that it works needs evidence that someone else could repeat, at no cost, without screenshots being the only proof.

Free trials are short (30 days for Confluent Cloud and Snowflake), so all preparation has to be finished before sign-up.

## Decision

1. **Run in personal trial accounts, set up and torn down in one session.** Confluent Cloud trial, Snowflake trial (Enterprise Edition, because masking policies need it), and an AWS account on the free plan. All in one AWS region (`eu-west-2`).
2. **Expected results come from the generator, not from the run.** `produce_sample_events.py --summary` prints the counts that landing, staging and marts must show for a given seed. Event IDs depend only on the seed, so re-running the producer adds whole copies to landing and changes nothing after de-duplication. That makes every step safe to re-run.
3. **Checks are a script with pass or fail lines.** `scripts/verify_snowflake.py` checks the counts and the governance rules:
   - landing is a whole number of producer runs;
   - staging and marts match the expected counts, with no duplicate events;
   - the reader role sees masked email addresses and cannot read landing;
   - neither the transformer nor the admin role can write to landing (ADR 0003).
   The script's logic is unit tested with a fake database, including the failure cases.
   Each check runs with `USE SECONDARY ROLES NONE`, so a user who holds all three roles cannot pass a reader check with the transformer's grants.
4. **Masking is applied by dbt.** Each `dbt build` replaces `DIM_CUSTOMER`, which drops a masking policy set by hand. A post-hook on the model sets the policy on every build.
5. **The Snowflake trust values are passed by a script.** `scripts/snowflake_trust_tfvars.py` reads the `DESC` output from Snowflake CLI and writes a tfvars JSON file for the second Terraform apply. It refuses to continue if Snowflake reports two different IAM users, which the module does not support.
6. **Every command appends to one log file**, which is the evidence. The README drops an "untested" label only for what the log shows passing.

## Consequences

- A run costs only trial credit, if the teardown stage is followed.
- The run proves one region, one topic and one Snowflake edition. Other combinations stay untested.
- Some behaviour can only be confirmed in the run: the Glue table name Tableflow uses for a topic with dots, the Kafka metadata column names, and how Snowflake reports the DESC values. The runbook reads each of these from the live account rather than assuming them.

## Pages checked (December 2026)

- Confluent, [Confluent Cloud Free Trial](https://docs.confluent.io/cloud/current/get-started/free-trial.html) and [Get started](https://www.confluent.io/get-started/): USD 400 credit for the first 30 days, organisation suspended when credit or time runs out.
- Snowflake, [Trial accounts](https://docs.snowflake.com/en/user-guide/admin-trial-account): 30 days or until the free balance is used, no payment details needed, account suspended at the end.
- Snowflake, [Understanding column-level security](https://docs.snowflake.com/en/user-guide/security-column-intro): masking needs Enterprise Edition or higher.
- AWS, [Choosing an AWS Free Tier plan](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html): free plan, USD 100 credit plus up to USD 100 more, six months, no charges unless upgraded; joining AWS Organizations upgrades the account automatically.
- Confluent Terraform provider, `docs/resources/confluent_tableflow_topic.md`, `confluent_catalog_integration.md` and `confluent_provider_integration.md` in the provider's GitHub repository (December 2026): arguments used by the modules match. `metadata_column_naming_scheme` defaults to `DEFAULT` (`$$`-prefixed columns) on AWS, which matches the dbt vars.

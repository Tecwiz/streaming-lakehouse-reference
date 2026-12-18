# Working rules for AI assistants in this repository

This project was built with agentic AI tools (Kiro agents and Claude) under the rules below. They apply to any assistant working here.

## Never

- Run `terraform apply`, `terraform destroy` or any command that changes cloud resources. Propose the command; a person runs it after reviewing the plan.
- Commit, push, open pull requests or change branches without being asked.
- Put credentials, account IDs, ARNs or real customer data in any file. Use placeholders and environment variables.
- Write to landing-layer Iceberg tables. Tableflow is the only writer (ADR 0003).
- Write to the Azure variant's landing lakehouse table. Fabric Eventstream is the only writer (ADR 0011).
- Output, log or write to a file the Event Hubs listen key, or add another shared access policy. Producers use Entra ID (ADR 0012).

## Always

- Check provider arguments against the current Terraform provider documentation before writing them; say which page you checked.
- Run `terraform fmt -recursive`, `terraform validate`, `dbt parse` and `ruff check` after changes and report the results, including failures. For the Azure variant, also `dbt parse` in `azure/dbt` and `checkov -d azure/terraform`.
- Keep the AWS and Azure dbt models in step: a change to one is made to the other, in that platform's SQL dialect.
- Check Azure and Fabric facts (tiers, trial terms, what Eventstream supports) against Microsoft Learn before relying on them, and record the page in the ADR.
- Keep decisions in `docs/adr` up to date when a change alters one; add a new ADR for a new decision.
- Mark anything not yet tested against a real account as untested.

## Style

- Plain British English, short sentences, no marketing language.
- SQL keywords in upper case in `snowflake/`, lower case in dbt models (dbt convention).
- Fabric Warehouse names are case-sensitive: keep schema, table and column names exactly as created.

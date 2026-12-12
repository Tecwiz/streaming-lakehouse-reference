# Working rules for AI assistants in this repository

This project was built with agentic AI tools (Kiro agents and Claude) under the rules below. They apply to any assistant working here.

## Never

- Run `terraform apply`, `terraform destroy` or any command that changes cloud resources. Propose the command; a person runs it after reviewing the plan.
- Commit, push, open pull requests or change branches without being asked.
- Put credentials, account IDs, ARNs or real customer data in any file. Use placeholders and environment variables.
- Write to landing-layer Iceberg tables. Tableflow is the only writer (ADR 0003).

## Always

- Check provider arguments against the current Terraform provider documentation before writing them; say which page you checked.
- Run `terraform fmt -recursive`, `terraform validate`, `dbt parse` and `ruff check` after changes and report the results, including failures.
- Keep decisions in `docs/adr` up to date when a change alters one; add a new ADR for a new decision.
- Mark anything not yet tested against a real account as untested.

## Style

- Plain British English, short sentences, no marketing language.
- SQL keywords in upper case in `snowflake/`, lower case in dbt models (dbt convention).

---
inclusion: always
---

# Platform rules for Kiro agents

- Plan only. Never run `terraform apply` or `destroy`; write the plan output to `notes/plan-<date>.txt` for review.
- One change per task. If a task needs changes in more than one module, stop and list them for approval first.
- New Tableflow products are added only through `terraform/environments/<env>/products.yaml`; never add `confluent_tableflow_topic` resources by hand.
- Every IAM policy change must be least privilege and scoped to the shared bucket, KMS key and Glue database. Explain each new action in the task summary.
- Schema changes to published topics must pass `FULL` compatibility (ADR 0004). If a change cannot, propose a new major-version topic instead.
- Long task instructions live in a file under `notes/tasks/`; the prompt points at the file.
- End every task with: files changed, commands run and their results, anything not verified.

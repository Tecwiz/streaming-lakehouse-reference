# ADR 0005: Manifest-driven onboarding

Status: Accepted

## Context

A platform may host 150 or more data products across several environments. Onboarding each one by hand (a ticket, a console change, a hand-written IAM policy) does not scale and drifts.

## Decision

- Everything shared is created once per environment by the `shared_environment` module: bucket, KMS key, Glue database, IAM roles, provider and catalog integrations.
- Each product is one entry in `products.yaml`. Terraform reads the file and creates one `confluent_tableflow_topic` per entry with `for_each`.

```yaml
products:
  - name: orders
    topic: orders.events.v1
    error_mode: SUSPEND
```

## Reasons

- A product team's change is a small, reviewable pull request.
- No per-product IAM or bucket work: all products share the per-environment set-up, isolated by Tableflow's per-topic folder layout and by Snowflake grants.
- The same file can be promoted between environments.

## Consequences

- The shared bucket is a shared blast radius. Use Snowflake grants (and Lake Formation, if adopted) to control which consumers read which tables.
- Tableflow provider integrations are capped per Confluent organisation, so sharing one per environment also keeps well inside that limit.

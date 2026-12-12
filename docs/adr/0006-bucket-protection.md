# ADR 0006: How the Iceberg bucket is protected

Status: Accepted

## Context

A security scan (Checkov) of the Terraform recommends S3 versioning, cross-region replication, event notifications and access logging on every bucket. Some of these fit a bucket of Iceberg tables written by Tableflow and some do not.

## Decision

| Control | Choice | Why |
|---|---|---|
| SSE-KMS with a customer-managed key, rotation on | Yes | Encryption under our own key; access to the key is limited to the Confluent and Snowflake roles through IAM |
| Block all public access, bucket-owner-enforced ownership | Yes | No public or cross-account object ownership |
| Lifecycle rule: abort incomplete multipart uploads after 7 days | Yes | Stops failed uploads accumulating cost |
| Server access logging | Optional (`access_log_bucket`) | Log buckets are usually owned centrally; switch on in shared environments, leave off in sandboxes |
| S3 versioning | No | Iceberg keeps its own snapshots. Versioning would also keep every file Tableflow compacts away, growing cost with no recovery benefit Iceberg does not already give |
| Cross-region replication | No | The tables are derived from Kafka. Recovery is to rematerialise from the topic, which requires topic retention to cover the history needed |
| Event notifications | No | No consumer needs them; Snowflake refreshes through the catalog |

## Consequences

- Recovery from deletion of the bucket depends on Kafka topic retention. Where a table's full history must survive, set topic retention to match, or revisit versioning or replication for that environment.
- Each decision not to apply a scan recommendation is recorded next to the resource as a Checkov skip that points to this ADR, so the scan stays clean and every exception is explained.

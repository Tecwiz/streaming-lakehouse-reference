# ADR 0007: Key-pair authentication for Snowflake CLI, dbt and the verify script

Status: Accepted

## Context

The dbt profile used `authenticator: externalbrowser`. That is browser-based single sign-on, and it only works where the Snowflake account has an identity provider set up. A personal trial account has none, so the profile could not connect to the account the pattern is first tested in.

Password sign-in is not a good fit for scripted steps either. Snowflake trial accounts cannot use Duo for multi-factor authentication, and a password in an environment variable is easy to leak into a log.

Three tools connect from a laptop: Snowflake CLI (runs the numbered SQL files), dbt, and `scripts/verify_snowflake.py`.

## Decision

- All three tools use key-pair authentication with the same private key, held outside the repository and outside synced folders, in `~/.lakehouse-trial/keys/` with file mode 600. Snowflake CLI uses its own config file in the same folder, so other Snowflake connections on the laptop are untouched.
- The person running set-up generates the key pair with `openssl` and registers the public key on their own user once, in Snowsight. The private key never leaves the laptop and is never typed into a file in the repository.
- `dbt/profiles.yml.example` reads `SNOWFLAKE_PRIVATE_KEY_PATH`. `externalbrowser` stays documented as the choice for accounts with an SSO identity provider.
- The numbered SQL files use Snowflake CLI template placeholders, so `snow sql -f ... -D name=value` runs them without hand edits. Snowsight users can still replace the placeholders by hand.

## Consequences

- The same instructions work on a trial account and on a company account with SSO.
- Anyone running the pattern has to protect a private key file. The runbook keeps it outside synced folders and deletes it at teardown.
- In a shared environment, dbt in CI should use its own service user (`TYPE = SERVICE`) and key pair, not a person's key.

## Pages checked (December 2026)

- Snowflake, [Trial accounts](https://docs.snowflake.com/en/user-guide/admin-trial-account): Duo MFA is not available on trial accounts.
- Snowflake, [Managing/Using federated authentication](https://docs.snowflake.com/en/user-guide/admin-security-fed-auth-use): browser-based SSO assumes an identity provider configured for the account.
- Snowflake, [Key-pair authentication and key-pair rotation](https://docs.snowflake.com/en/user-guide/key-pair-auth): `openssl` commands and `ALTER USER ... SET RSA_PUBLIC_KEY`.
- Snowflake, [Executing SQL statements](https://docs.snowflake.com/en/developer-guide/snowflake-cli/sql/execute-sql): `-D` variables and the `<% name %>` template syntax, enabled by default.
- Snowflake, [snow connection add](https://docs.snowflake.com/en/developer-guide/snowflake-cli/command-reference/connection-commands/add-connection): `--authenticator` and `--private-key-file` flags.
- dbt-snowflake 1.12 source: the profile accepts `private_key_path`.

# Runbook: the Snowflake half of the pattern, without Confluent or AWS

This runbook proves everything after landing on a Snowflake trial account: the three-role set-up, a landing table that only one writer can change, the dbt models (incremental de-duplication and dimensional marts), the email masking policy applied by dbt, and the verify script's 11 checks. A loader role stands in for Tableflow as that one writer, because no Confluent account was available. Why, and what it does not prove, is in [ADR 0010](adr/0010-stand-in-loader-for-the-snowflake-half.md).

It continues [runbook-real-account.md](runbook-real-account.md): Stages 0 to 2 there (tools, Snowflake sign-up and key, gateway live tests) come first.

Status: **passed** on 28 December 2026 on a Snowflake trial account (Enterprise, AWS eu-west-2): roles, stand-in landing table, grants and masking policy, load of 893 events, dbt build (19 of 19) and an incremental second build (19 of 19), and the verify script (11 of 11).

## How it works

- Run a stage with this one line in macOS Terminal, changing the number:

  ~~~text
  S=3; awk -v s="## Stage $S:" 'index($0,s)==1{f=1;next} /^## /{f=0} f&&/^```bash/{c=1;next} f&&c&&/^```/{c=0} f&&c' ~/Documents/Brand-Portfolio/item1-snowflake-runbook.md > /tmp/item1-stage.sh && zsh /tmp/item1-stage.sh
  ~~~

- Every check prints `PASS` or `FAIL` into the same log as Stages 0 to 2 (`~/Documents/Brand-Portfolio/test-logs/item1-real-account-<date>.log`).
- Both stages are safe to run again. Loading again adds a whole copy of the events, which the verify script expects.
- Nothing asks for a password: Snowflake CLI, dbt, the loader and the verify script all sign in with the key from Stage 2.

| Stage | What | Time |
|---|---|---|
| 3 | Roles, warehouse, stand-in landing table, grants, load, dbt build twice, verify | 10 min |
| 4 | Drop everything this runbook created | 2 min |

Snowflake trial: USD 400 or 30 days, whichever comes first. This run uses an X-Small warehouse that suspends after 60 seconds. Do not add a card.

---

## Stage 3: set up, load, build and verify

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 3 (Snowflake stand-in): set up, load, dbt and verify"
cd "$REF"
t "snowflake 01 roles, warehouse and databases" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/01_roles_and_warehouse.sql -D "admin_user=$SNOWFLAKE_USER"
t "snowflake 04s stand-in landing table (loader role is the only writer)" snowc sql -c lakehouse-trial --enable-templating STANDARD -f snowflake/04s_landing_table_standin.sql -D "admin_user=$SNOWFLAKE_USER"
t "snowflake 05 grants and masking policy" snowc sql -c lakehouse-trial -f snowflake/05_grants_and_policies.sql
. .venv/bin/activate
export SNOWFLAKE_PRIVATE_KEY_PATH="$KEYS/kev.p8"                         # the loader, dbt and the verify script use your key
t "load 300 sample orders as the loader role" python scripts/load_landing_standin.py --orders 300
t "dbt debug" dbt debug --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt" --target dev
t "dbt build (staging, marts, tests, masking post-hook)" dbt build --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt" --target dev
t "dbt build again (incremental run: no new rows, same counts)" dbt build --project-dir dbt --profiles-dir "$TRIAL_HOME/dbt" --target dev
t "verify against expected counts and governance rules" python scripts/verify_snowflake.py --expected "$TRIAL_HOME/expected.json"
deactivate
grep -c '^PASS' "$LOG"; grep '^FAIL' "$LOG" || echo "No failures so far."
```

The verify script runs each check with one role only (`USE SECONDARY ROLES NONE`), so a reader check cannot pass on the transformer's grants. Two of its checks send an `INSERT` that Snowflake must refuse: they prove that neither the transformer nor the landing schema's owner can write to landing.

If `dbt build` fails, send the log: the error names the model and the line.

## Stage 4: tear down

```bash
setopt interactivecomments 2>/dev/null || true
. "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
note "Stage 4 (Snowflake stand-in): teardown"
t "snowflake: drop the pattern's database, warehouse and roles" snowc sql -c lakehouse-trial -q "USE ROLE ACCOUNTADMIN; DROP DATABASE IF EXISTS LAKEHOUSE; DROP WAREHOUSE IF EXISTS LAKEHOUSE_WH; DROP ROLE IF EXISTS LAKEHOUSE_LOADER; DROP ROLE IF EXISTS LAKEHOUSE_READER; DROP ROLE IF EXISTS LAKEHOUSE_TRANSFORMER; DROP ROLE IF EXISTS LAKEHOUSE_ADMIN"
note "Pattern objects dropped. The gateway's objects stay until its own teardown or the end of the trial."
```

## Pages checked (December 2026)

- Snowflake, [Overview of access control](https://docs.snowflake.com/en/user-guide/security-access-control-overview): each object is owned by one role, and access is denied unless allowed by a grant.
- Snowflake, [Access control privileges](https://docs.snowflake.com/en/user-guide/security-access-control-privileges): `INSERT` is a privilege on the table itself, so the landing schema's owner cannot insert into a table another role owns unless it is granted. The verify script tests this live rather than relying on the page.
- Snowflake, [GRANT OWNERSHIP](https://docs.snowflake.com/en/sql-reference/sql/grant-ownership) with `COPY CURRENT GRANTS`.
- Snowflake CLI templating (`--enable-templating STANDARD`, `<% name %>`) is the same as in runbook-real-account.md, where Stage 2 used it successfully on 27 December 2026.

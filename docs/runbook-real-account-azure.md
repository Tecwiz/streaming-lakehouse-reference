# Runbook: run the Azure variant against real accounts

This runbook takes the Azure variant (Event Hubs, Fabric Eventstream, Lakehouse and Warehouse, see [ADR 0011](adr/0011-azure-variant-event-hubs-and-fabric.md)) from a tested design to a proven run, on a Mac, in one sitting.

Status: **untested**. Every command has been checked against the official documentation listed at the end, and the scripts it calls have unit tests, but the runbook itself has not yet been run end to end. The first run is the test.

## How it works

- Each stage is one block. Run a stage with this one line in macOS Terminal, changing the number (it copies the stage out of this file into a script and runs it):

  ~~~text
  S=0; awk -v s="## Stage $S:" 'index($0,s)==1{f=1;next} /^## /{f=0} f&&/^```bash/{c=1;next} f&&c&&/^```/{c=0} f&&c' ~/Documents/Brand-Portfolio/item2-runbook.md > /tmp/item2-stage.sh && zsh /tmp/item2-stage.sh
  ~~~

- Every check prints `PASS` or `FAIL` and is appended, with its output, to `~/Documents/Brand-Portfolio/test-logs/item2-azure-account-<date>.log`. That log is the evidence.
- Every stage is safe to run again. Re-running after a fix picks up where it failed.
- You sign in to each service yourself, in the browser. No password, key or token is typed into a file or written to the log. The one key in the design (Fabric's listen-only key, [ADR 0012](adr/0012-entra-sign-in-and-one-listen-key.md)) goes from Azure to your clipboard and you paste it into Fabric; it is never shown or saved.
- The Azure CLI keeps this run's sign-in in `~/.lakehouse-trial-azure/azure-cli`, so any other Azure sign-in on the Mac is untouched.
- Stages 2 and 7 show a Terraform plan and stop. Read it, then type `yes` to go on. Anything else stops the stage.
- Stages 1, 3 and 4 are mostly clicks in the browser. Their blocks only record names and check the result.

| Stage | What | Needs | Time |
|---|---|---|---|
| 0 | Install tools and run every offline check | Nothing | 20 min |
| 1 | Sign up for Azure, add a work user, start the Fabric trial | Browser | 40 min |
| 2 | Azure CLI sign-in, Terraform plan and apply (Event Hubs) | Azure | 15 min |
| 3 | Fabric workspace, lakehouse and warehouse; test the SQL connection | Fabric | 15 min |
| 4 | Eventstream from Event Hubs to the lakehouse | Azure, Fabric | 15 min |
| 5 | Send the sample events and wait for the landing table | Azure, Fabric | 20 min |
| 6 | dbt build and the verify script | Fabric | 15 min |
| 7 | Tear down | Azure, Fabric | 15 min |

About 2.5 hours in total, much of it waiting for sign-up checks and for Eventstream to write.

## Before you start: stay inside the free trials

| Service | Trial | Do not |
|---|---|---|
| Azure free account | USD 200 credit to use within 30 days. Sign-up needs a phone number and a credit or debit card for identity checks (a small temporary hold may appear and is released). You are not charged unless you move to pay-as-you-go. When the 30 days or the credit run out, the subscription is disabled unless you upgrade. One free account per person. | Do not upgrade to pay-as-you-go and do not remove the spending limit. Do not buy anything in the Marketplace. Use region **UK South**. |
| Microsoft Fabric trial | 60 days, free, no payment details. Needs a work-style account, so you use a user you create in the Azure account's own Microsoft Entra tenant. New tenants may get a smaller (F4) trial capacity, which is enough here. At the end, Fabric items stop working and data is kept for 14 days. | Do not buy a Fabric capacity or a Power BI licence. Do not start trials in an employer's or a client's tenant. |

Use a personal account, never an employer's or a client's. The Event Hubs namespace (Standard tier, one throughput unit) is paid for from the Azure credit by the hour, so tear it down the same day (Stage 7).

---

## Stage 0: install tools and run every offline check (no accounts needed)

First copy the delivered folder so that `~/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference` exists. The Microsoft ODBC driver install line accepts Microsoft's licence terms for the driver (`HOMEBREW_ACCEPT_EULA=Y`).

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"   # paths, log file and helpers
note "Stage 0: tools and offline checks"
brew install azure-cli unixodbc                                                # Azure CLI and the ODBC driver manager
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release   # Microsoft's own tap for the SQL driver
HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18                                # ODBC Driver 18, used by dbt and the verify script
t "tool versions" sh -c 'az version --query "\"azure-cli\"" -o tsv; terraform version | head -1; python3.12 --version'
t "ODBC Driver 18 is registered" odbcinst -q -d -n "ODBC Driver 18 for SQL Server"
cd "$REF" && { [ -d .venv-azure ] || python3.12 -m venv .venv-azure; } && venv_on   # Python environment for this run
t "install Python packages" pip install -q "ruff==0.17.7" "pytest>=8" "jsonschema>=4.20" "checkov==3.4.14" "dbt-fabric>=1.9" "confluent-kafka>=2.6" "azure-identity>=1.19" "pyodbc>=5.1" "schema-change-guard @ git+https://github.com/Tecwiz/schema-change-guard@v0.1.0"
t "ruff" ruff check scripts tests azure/scripts
t "ruff format" ruff format --check scripts tests azure/scripts
t "unit tests" pytest -q tests
t "terraform fmt (Azure)" terraform fmt -check -recursive azure/terraform
t "terraform validate (Azure)" sh -c 'terraform -chdir=azure/terraform init -backend=false -input=false >/dev/null && terraform -chdir=azure/terraform validate'
t "checkov (Azure)" checkov -d azure/terraform --framework terraform --compact --quiet
mkdir -p "$TRIAL_HOME/dbt" && cp azure/dbt/profiles.yml.example "$TRIAL_HOME/dbt/profiles.yml"   # dbt profile for this run only; ~/.dbt is not touched
t "dbt parse (Fabric project)" sh -c 'cd azure/dbt && FABRIC_SQL_ENDPOINT=offline dbt parse --profiles-dir "$TRIAL_HOME/dbt"'
t "producer dry run (every event checked against the schema)" sh -c 'python azure/scripts/produce_to_event_hubs.py --dry-run --orders 300 > /dev/null'
python azure/scripts/produce_to_event_hubs.py --summary --orders 300 > "$TRIAL_HOME/expected.json"   # counts the verify step expects
t "expected counts" cat "$TRIAL_HOME/expected.json"
python3 -c 'import json,sys; s=json.load(open("schemas/order_event.schema.json")); s["properties"]["total_amount"]["type"]="string"; json.dump(s, open(sys.argv[1], "w"))' "$TRIAL_HOME/breaking.schema.json"   # a deliberately breaking change
t "schema guard passes an unchanged schema" schema-guard compare schemas/order_event.schema.json schemas/order_event.schema.json --mode FULL
t "schema guard flags a breaking change (this check expects exit 1)" sh -c '! schema-guard compare schemas/order_event.schema.json "$TRIAL_HOME/breaking.schema.json" --mode FULL'
deactivate
summary
```

If anything fails here, stop and send the log. Do not sign up for anything yet.

## Stage 1: sign up (browser) and record the tenant name

1. **Azure free account**: go to azure.microsoft.com/free and choose **Try Azure for free**. Sign in with a personal Microsoft account. Complete the phone and card checks. Do not choose pay-as-you-go.
2. **A work user for Fabric**: in the Azure portal open **Microsoft Entra ID**, then **Users**, **New user**, **Create new user**. User principal name: `lakehouse-admin` (the domain ends in `.onmicrosoft.com`). Set the password yourself. Note the full user principal name.
3. **Let that user run Terraform**: in the portal open **Subscriptions**, your subscription, **Access control (IAM)**, **Add role assignment**. Role: **Owner** (Privileged administrator roles tab). Members: `lakehouse-admin`. On the Conditions tab choose the option that lets the user assign roles except Owner and the access-administrator roles. Owner is needed because the Terraform grants one role (Event Hubs Data Sender) to the user who runs it.
4. **Fabric trial**: open app.fabric.microsoft.com in a private browser window and sign in as `lakehouse-admin@...onmicrosoft.com`. Change the password and set up MFA when asked. Accept the free Fabric licence if offered. Open the account menu (your initials, top right), choose **Free trial** (or **Start trial**), keep the suggested region and choose **Activate**.

If step 4 says a trial cannot be started for this tenant, stop here and send the log; the troubleshooting section below has the known fixes.

Then run this stage. It asks for the tenant's domain and remembers it on this Mac only.

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 1: signed up"
printf 'Tenant domain (the part after @, ending .onmicrosoft.com): '; read -r v; setting AZ_TENANT "$v"   # used for az login
setting TRIAL_START "$(date +%F)"                                                     # to work out trial end dates later
note "Azure credit ends 30 days after $TRIAL_START at the latest; the Fabric trial ends 60 days after activation."
t "tenant domain recorded" sh -c 'case "$AZ_TENANT" in *.onmicrosoft.com) echo "$AZ_TENANT";; *) echo "expected a name ending .onmicrosoft.com"; exit 1;; esac'
```

## Stage 2: Azure CLI sign-in and Event Hubs (Terraform)

The first command prints a code and a web address. Open it, sign in as `lakehouse-admin`, and come back.

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 2: Azure sign-in and Terraform"
az account show >/dev/null 2>&1 || az login --use-device-code --tenant "$AZ_TENANT" >/dev/null   # browser sign-in with a code; nothing is typed here
t "signed in as the work user" az account show --query "{user:user.name, subscription:name, state:state}" -o table
t "Event Hubs provider registered" sh -c 'az provider register --namespace Microsoft.EventHub --wait && az provider show --namespace Microsoft.EventHub --query registrationState -o tsv'
[ -n "${NAME_SUFFIX:-}" ] || setting NAME_SUFFIX "$(openssl rand -hex 3)"            # makes the namespace name unique; kept for re-runs and teardown
t "terraform init" tfaz init -input=false
t "terraform plan" tfaz plan -input=false -var "name_suffix=$NAME_SUFFIX" -out tfplan
printf 'Read the plan above. Type yes to apply it: '; read -r ok
if [ "$ok" = yes ]; then t "terraform apply" tfaz apply -input=false tfplan; else note "apply skipped"; fi
setting EVENTHUBS_NAMESPACE "$(tfaz output -raw eventhubs_namespace)"
setting AZ_RESOURCE_GROUP "$(tfaz output -raw resource_group)"
t "event hub is active with 2 partitions" az eventhubs eventhub show -g "$AZ_RESOURCE_GROUP" --namespace-name "$EVENTHUBS_NAMESPACE" -n orders.events.v1 --query "{name:name, partitions:partitionCount, status:status}" -o table
t "Fabric's key is listen-only" sh -c 'r=$(az eventhubs eventhub authorization-rule show -g "$AZ_RESOURCE_GROUP" --namespace-name "$EVENTHUBS_NAMESPACE" --eventhub-name orders.events.v1 -n fabric-eventstream-listen --query "rights" -o tsv); echo "rights: $r"; [ "$r" = Listen ]'
t "only the built-in namespace key exists (no extra namespace-wide keys)" sh -c 'k=$(az eventhubs namespace authorization-rule list -g "$AZ_RESOURCE_GROUP" --namespace-name "$EVENTHUBS_NAMESPACE" --query "[].name" -o tsv); echo "$k"; [ "$k" = RootManageSharedAccessKey ]'
summary
```

## Stage 3: Fabric workspace, lakehouse and warehouse

In Fabric, signed in as `lakehouse-admin`:

1. **Workspaces**, **New workspace**. Name: `lakehouse-reference-azure`. Under **Advanced**, license mode **Trial**. Apply.
2. In the workspace, **New item**, **Lakehouse**. Name: `lakehouse_landing`. Create.
3. **New item**, **Warehouse**. Name: `lakehouse_wh`. Create.
4. In the warehouse, open **Settings** (or the **...** menu), then **SQL endpoint** or **Copy SQL connection string**. Copy the host name, which ends in `.datawarehouse.fabric.microsoft.com`.

Then run this stage. It asks for that host name.

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 3: Fabric items"
printf 'Warehouse SQL connection string (host name): '; read -r v; setting FABRIC_SQL_ENDPOINT "${v#tcp:}"   # not secret: it only says where to connect
cd "$REF" && venv_on
t "dbt can sign in to the warehouse with the Azure CLI" sh -c 'cd azure/dbt && dbt debug --profiles-dir "$TRIAL_HOME/dbt"'
deactivate
summary
```

## Stage 4: Eventstream from Event Hubs to the lakehouse

The first block line puts Fabric's listen-only key on your clipboard. The key is not shown or logged.

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 4: Eventstream"
az eventhubs eventhub authorization-rule keys list -g "$AZ_RESOURCE_GROUP" --namespace-name "$EVENTHUBS_NAMESPACE" --eventhub-name orders.events.v1 -n fabric-eventstream-listen --query primaryKey -o tsv | tr -d '\n' | pbcopy   # key to clipboard only
echo "Namespace: $EVENTHUBS_NAMESPACE   Event hub: orders.events.v1   Policy: fabric-eventstream-listen   Consumer group: fabric-eventstream"
printf 'The key is on your clipboard. Do the Eventstream steps in Fabric, then press Return here: '; read -r _
pbcopy < /dev/null                                                                   # clear the clipboard
note "Eventstream set up by hand in the Fabric portal (steps in the runbook)."
t "clipboard cleared" sh -c '[ -z "$(pbpaste)" ] && echo cleared'
```

While the stage waits, in the Fabric workspace:

1. **New item**, **Eventstream**. Name: `orders_events_stream`. Create.
2. **Add source** (or **Connect data sources**), **Azure Event Hubs**, **Connect**.
3. **New connection**: Event Hub namespace = the namespace printed above; Event Hub = `orders.events.v1`; Connection name = `eh-orders-listen`; Authentication kind = **Shared Access Key**; Shared Access Key Name = `fabric-eventstream-listen`; Shared Access Key = paste (Cmd+V). **Connect**.
4. Consumer group: `fabric-eventstream`. Data format: **Json**. **Next**, **Add**.
5. **Add destination**, **Lakehouse**. Workspace `lakehouse-reference-azure`, lakehouse `lakehouse_landing`, Delta table: new, named `orders_events`. Input data format: **Json**. Save.
6. **Publish**. Wait until the source and destination both show as active.

Then press Return in Terminal.

## Stage 5: send the sample events and wait for the landing table

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 5: produce and land"
cd "$REF" && venv_on
t "send 300 orders to Event Hubs with an Entra ID token" python azure/scripts/produce_to_event_hubs.py --namespace "$EVENTHUBS_NAMESPACE" --orders 300
t "Eventstream wrote every event to the landing table" python azure/scripts/verify_fabric.py --expected "$TRIAL_HOME/expected.json" --wait-for-landing 20
t "landing table columns" python azure/scripts/verify_fabric.py --expected "$TRIAL_HOME/expected.json" --describe-landing
t "landing has the metadata columns dbt reads" sh -c 'python azure/scripts/verify_fabric.py --expected "$TRIAL_HOME/expected.json" --describe-landing | cut -f1 | grep -cxE "EventEnqueuedUtcTime|PartitionId" | grep -qx 2 && echo "EventEnqueuedUtcTime and PartitionId present"'
deactivate
summary
```

If the send fails with an authorisation error, the role from Stage 2 may still be spreading: wait five minutes and run Stage 5 again. Nothing was sent, because the script checks access first.

If only the last check fails, Eventstream named its columns differently. Stage 6 still works: set `DBT_EXTRA` as the note in Stage 6 says.

## Stage 6: dbt build and verify

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 6: dbt build and verify"
cd "$REF" && venv_on
# If Stage 5's column check failed, run once before this stage:  setting DBT_EXTRA '{enqueued_time_column: "", partition_column: ""}'
t "dbt build (staging, marts, tests, email mask)" sh -c 'cd azure/dbt && dbt build --profiles-dir "$TRIAL_HOME/dbt" ${DBT_EXTRA:+--vars "$DBT_EXTRA"}'
t "verify against the expected counts and governance rules" python azure/scripts/verify_fabric.py --expected "$TRIAL_HOME/expected.json"
deactivate
summary
```

Stages 5 and 6 can be run again: sending again adds a whole copy of the events to landing (the check expects a whole number of copies), and staging removes the copies.

## Stage 7: tear down

In Fabric first: open the workspace `lakehouse-reference-azure`, **Workspace settings**, **General**, **Remove this workspace**. That deletes the Eventstream, its connection to Event Hubs, the lakehouse and the warehouse. Then run this stage.

```bash
. "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
note "Stage 7: teardown"
t "terraform plan -destroy" tfaz plan -destroy -input=false -var "name_suffix=$NAME_SUFFIX" -out destroy.tfplan
printf 'Read the plan above. Type yes to delete these Azure resources: '; read -r ok
if [ "$ok" = yes ]; then t "terraform destroy" tfaz apply -input=false destroy.tfplan; else note "destroy skipped"; fi
t "resource group is gone" sh -c '[ "$(az group exists -n "$AZ_RESOURCE_GROUP")" = false ] && echo "rg deleted"'
t "no resources left in the subscription" sh -c 'n=$(az resource list --query "length(@)" -o tsv); echo "$n resources"; [ "$n" = 0 ]'
az logout 2>/dev/null; rm -rf "$AZURE_CONFIG_DIR"                                    # sign out and remove this run's Azure CLI tokens
note "Teardown done. Azure credit ends 30 days after $TRIAL_START unless used up first. Do not upgrade."
summary
```

After teardown, leave the Azure account as it is. It is disabled when the credit or the 30 days run out, unless you upgrade. The Fabric trial ends by itself after 60 days.

## Troubleshooting

| Symptom | What to do |
|---|---|
| Fabric says it cannot start a trial for this tenant | In the Azure portal, **Microsoft Entra ID**, **Roles and administrators**, give `lakehouse-admin` the **Fabric Administrator** role. Sign in to Fabric as `lakehouse-admin`, open **Settings**, **Admin portal**, **Tenant settings**, and check that **Users can try Microsoft Fabric paid features** is on. Try the trial again. If it still fails, stop and send the log: a paid Fabric capacity would cost money and is out of scope. |
| `az login` shows no subscription | The Owner role from Stage 1 step 3 is missing or still spreading. Check it in the portal and run Stage 2 again after a few minutes. |
| Producer: "Could not reach orders.events.v1" | The Data Sender role is still spreading. Wait five minutes and run Stage 5 again. |
| Landing check keeps waiting | Open the Eventstream and check both the source and the lakehouse destination are active and show events. Then run Stage 5 again: it sends another whole copy, which the checks allow. |
| `dbt debug` fails with an ODBC error | Run `odbcinst -q -d` and check that **ODBC Driver 18 for SQL Server** is listed (Stage 0). |

## Pages checked (December 2026)

- Microsoft, [Azure free account offer](https://azure.microsoft.com/en-us/offers/ms-azr-0017g/) and [Azure free account FAQ](https://azure.microsoft.com/free/free-account-faq): USD 200 credit within 30 days; card and phone needed to sign up; no charge unless you move to pay-as-you-go.
- Microsoft Learn, [Fabric trial capacity](https://learn.microsoft.com/fabric/get-started/fabric-trial) (updated 26 November 2026): 60 days, F4 or F64, data kept 14 days after the end, Private Link disabled on trials.
- Microsoft Learn Q&A, [Fabric without a corporate email](https://learn.microsoft.com/en-us/answers/questions/5911904/how-to-get-access-to-ms-fabric-if-i-dont-have-a-co): create a user in the Azure account's Entra tenant and start the trial as that user. This is a community answer, not product documentation, so Stage 1 checks it.
- Microsoft Learn, [Add an Azure Event Hubs source to an eventstream](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-source-azure-event-hubs): the connection takes a shared access key name and key.
- Microsoft Learn, [Add a lakehouse destination to an eventstream](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-destination-lakehouse).
- Microsoft Learn, [Event Hubs for Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview) and [Authenticate an application with Microsoft Entra ID](https://learn.microsoft.com/en-us/azure/event-hubs/authenticate-application): `SASL_SSL` with `OAUTHBEARER`, and the Data Sender role.
- Microsoft, [Event Hubs pricing](https://azure.microsoft.com/en-gb/pricing/details/event-hubs/): Kafka needs Standard tier or above; throughput units are billed hourly.
- Microsoft Learn, [Set up dbt for Fabric Data Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/tutorial-setup-dbt) and dbt, [Fabric setup](https://docs.getdbt.com/docs/core/connect-data-platform/fabric-setup): `authentication: CLI` and ODBC Driver 18.
- Microsoft Learn, [Dynamic data masking in Fabric data warehousing](https://learn.microsoft.com/fabric/data-warehouse/dynamic-data-masking) and [Lakehouse SQL analytics endpoint](https://learn.microsoft.com/fabric/data-engineering/lakehouse-sql-analytics-endpoint).

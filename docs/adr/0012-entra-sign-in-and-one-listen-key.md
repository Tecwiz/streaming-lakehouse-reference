# ADR 0012: Entra ID sign-in everywhere, and one listen-only key for Eventstream

Status: Proposed (untested against live accounts)

## Context

On AWS the tools sign in with key pairs (ADR 0007). On Azure, every tool in the variant can use Microsoft Entra ID through the Azure CLI, which avoids keys altogether, with one exception: the Fabric Eventstream source for Azure Event Hubs only accepts a shared access key. Microsoft's own forum answer (2025) says the "Organizational account" option does not work for this source and that workspace identity is planned.

## Decision

1. **One sign-in, through the Azure CLI.** The person running the trial signs in once with `az login --use-device-code` as a user in the trial tenant. Terraform (azurerm), the producer (`azure-identity` `AzureCliCredential` feeding the Kafka `OAUTHBEARER` callback), dbt-fabric (`authentication: CLI`) and `verify_fabric.py` (access token passed to the ODBC driver) all reuse it. No password, key or token is in any file.
2. **The producer sends with a role, not a key.** Terraform gives the signed-in user **Azure Event Hubs Data Sender** on the namespace. The namespace holds one event hub. The namespace is the scope because Kafka clients read namespace metadata before sending.
3. **One key, as small as possible.** For Eventstream only, Terraform creates a shared access policy on the one event hub with **Listen** only. It is never a Terraform output. The runbook copies it from Azure to the clipboard, the person pastes it into the Fabric connection, and the clipboard is cleared. `local_authentication_enabled` stays on for this reason.
4. **A separate CLI profile.** The runbook sets `AZURE_CONFIG_DIR` to a folder for this run, so other Azure sign-ins on the same Mac are untouched, and teardown deletes it.

## Consequences

- If the listen key leaked, it would allow reading this one event hub until the namespace is destroyed. Teardown destroys it the same day.
- When Eventstream supports workspace identity for Event Hubs, switch to it, set `local_authentication_enabled = false` and drop the policy.
- Role assignments can take a few minutes to apply. The producer checks access before it sends anything, so a failed first try leaves nothing half-sent.
- The trial user needs Owner on the subscription because Terraform creates a role assignment. In a real platform this would be a pipeline identity with a narrower role.

## Pages checked (December 2026)

- Microsoft Learn, [Add an Azure Event Hubs source to an eventstream](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-source-azure-event-hubs): authentication kind is Shared Access Key.
- Microsoft Fabric Community, [Eventstream connection with Event Hub](https://community.fabric.microsoft.com/t5/Eventstream/Eventstream-connection-with-Event-Hub/m-p/4780787): only key-based authentication is supported for this source; workspace identity planned.
- Microsoft Learn, [Event Hubs for Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview): OAuth 2.0 with `SASL_SSL` and `OAUTHBEARER`.
- Microsoft Learn, [Authenticate an application with Microsoft Entra ID to access Event Hubs](https://learn.microsoft.com/en-us/azure/event-hubs/authenticate-application): Data Sender and Data Receiver roles.
- Microsoft Learn, [Set up dbt for Fabric Data Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/tutorial-setup-dbt): CLI authentication recommended for interactive work.

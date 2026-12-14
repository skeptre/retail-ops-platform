# Azure setup

How to take the pipeline from "runs on my laptop" to "runs in Azure every
Monday". About 20 minutes, most of it waiting for Azure.

```mermaid
flowchart TD
    A["1. Create an Azure free account"] --> B["2. Install the Azure CLI<br/>and the GitHub CLI"]
    B --> C["3. az login + gh auth login"]
    C --> D["4. .\infra\deploy.ps1"]
    D --> E["5. Run the workflow once by hand"]
    E --> F["Scheduled: every Monday 05:17 UTC"]

    D -.creates.-> R1["Resource group<br/>rg-retail-ops"]
    D -.creates.-> R2["Storage account<br/>container: datalake"]
    D -.creates.-> R3["PostgreSQL Flexible Server<br/>B1MS, database retail_ops"]
    D -.creates.-> R4["Entra app<br/>gh-retail-ops-pipeline"]
    D -.sets.-> R5["GitHub secrets<br/>and variables"]
```

## 1. Create an Azure free account

Sign up at <https://azure.microsoft.com/free>. This is the one step nobody
else can do for you: it needs your identity and a payment card for
verification.

For the first 12 months the free account includes, each month:

- 750 hours of a Burstable **B1MS** PostgreSQL Flexible Server (enough to
  leave one server on all month), with 32 GB of storage
- 5 GB of locally redundant hot Blob Storage

This project uses one B1MS server and well under 1 GB of blobs, so it fits.
**After 12 months the same resources are billed.** Put a reminder in your
calendar for month 11 and run the teardown script, or accept the cost.

## 2. Install the tools

```powershell
winget install Microsoft.AzureCLI
winget install GitHub.cli        # optional, lets the script set the GitHub secrets
```

Close and reopen PowerShell afterwards so both are on your PATH.

## 3. Sign in

```powershell
az login
gh auth login
```

If `az account show` lists more than one subscription, pick the free one:
`az account set --subscription "<name>"`.

## 4. Deploy

From the repository root:

```powershell
.\infra\deploy.ps1 -BudgetEmail you@example.com
```

The script shows which subscription it will use and asks before creating
anything. It then:

| Step | What | Why |
| --- | --- | --- |
| Resource group | `rg-retail-ops` in UK South | One container for everything, so teardown is one delete |
| Identity | Entra app `gh-retail-ops-pipeline` with a federated credential for `master` | GitHub Actions signs in with a short-lived token. No client secret exists |
| Password | 32 random characters, generated on your machine | Never printed, never committed |
| Bicep deploy | Storage account, container, PostgreSQL server, database, firewall rule for your IP, roles, budget | Defined in `infra/main.bicep`, so the whole setup can be rebuilt |
| `.env.azure` | Connection details for your machine (git-ignored) | Lets you run the API or the pipeline locally against Azure |
| GitHub | 4 secrets and 3 variables on the repository | What the workflow reads |

`-BudgetEmail` adds a budget of 5 (in your subscription's currency) per
month. Azure emails you at 50% actual spend and when the forecast passes
100%. A budget alerts; it does not stop spending.

Running the script again is safe. It updates what exists and rotates the
database password.

### What the pipeline identity is allowed to do

| Role | Scope | Allows |
| --- | --- | --- |
| Storage Blob Data Contributor | the storage account | Read and write blobs. No access to account keys (they are disabled) |
| Retail Ops Firewall Operator (custom) | the PostgreSQL server | Add and remove firewall rules. Cannot read the password, resize or delete the server |

### If the gh CLI is not installed

The script prints the values. Add them at
`https://github.com/skeptre/retail-ops-platform/settings/secrets/actions`:

- **Secrets:** `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`,
  `DATABASE_URL` (copy the line from `.env.azure`)
- **Variables:** `AZURE_RESOURCE_GROUP`, `AZURE_POSTGRES_SERVER`,
  `AZURE_STORAGE_ACCOUNT`

## 5. First run

The workflow file must be on `master` for the schedule to exist, so merge the
pull request first. Then:

1. Open **Actions → Weekly pipeline → Run workflow**.
2. The first run takes roughly 10 to 15 minutes: it downloads the workbook,
   parses it (the slow part) and loads about a million rows.
3. Open the finished run. The summary shows rows loaded, the quarantine rate
   and the revenue totals.

Later runs find the Parquet copy in Blob Storage and skip the parse.

Until the `AZURE_STORAGE_ACCOUNT` variable exists the job skips itself, so
merging before you deploy does not produce failed runs.

## 6. Use the data from your machine

```powershell
Copy-Item .env.azure .env        # keep a copy of your local .env first
uvicorn src.api.main:app --reload
# http://localhost:8000/docs now serves the Azure data
```

`deploy.ps1` added a firewall rule for the IP you had at the time. If your IP
changes, run the script again or edit the rule named `deployer` in the portal
(PostgreSQL server → Networking).

## Things to know

- **Schedules pause on quiet public repos.** GitHub disables scheduled
  workflows after 60 days without repository activity, and a scheduled run
  does not count as activity. GitHub emails you first; re-enable it on the
  Actions tab.
- **Cron runs late.** Scheduled runs can start several minutes after the
  time in the workflow, more at busy times.
- **Stopping the server.** `az postgres flexible-server stop` pauses compute
  billing, but Azure starts a stopped server again after 7 days.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| Deploy fails with a message about the location or SKU being restricted | Some new subscriptions cannot create PostgreSQL servers in every region | Run teardown, then `.\infra\deploy.ps1 -Location northeurope` (or another region) |
| Deploy fails on the role assignment with "does not exist" | The new identity or custom role has not reached every Azure directory server yet | Wait a minute and run the script again |
| Workflow fails at "Sign in to Azure" with "No matching federated identity record found" | The federated credential does not match the branch that ran | The credential trusts `master` only. Run the workflow from `master` |
| Workflow fails at "Wait until the database accepts connections" | The server is stopped, or the firewall rule was not created | Start the server; check the "Open the database firewall" step |
| Workflow fails with `Quality checks failed` | The download was incomplete or the source changed | The previous load is still in place. Read the failed checks in the log, then re-run |
| Local connection refused | Your IP changed | Run `deploy.ps1` again |

## Teardown

```powershell
.\infra\teardown.ps1
```

Deletes the resource group and the Entra app after you type the resource
group name. Then delete the `AZURE_STORAGE_ACCOUNT` repository variable so
the weekly workflow skips itself.

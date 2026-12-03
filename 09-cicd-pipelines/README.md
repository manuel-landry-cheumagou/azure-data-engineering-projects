# Project 09 — CI/CD for data pipelines

Take the Project 01 retail ETL pipeline and deploy it the way production
teams do: every push is validated, every pull request shows a what-if of
what would change, merging to `main` deploys to dev automatically, and
prod deploys only after a human approves it. Authentication uses OIDC
federated credentials — there is no client secret stored anywhere, not in
the repo and not in GitHub.

## What this project proves

- **GitHub Actions CI** — Bicep build + lint, JSON validation, Python
  compile, shell syntax check, and workflow YAML validation on every
  push and pull request.
- **GitHub Actions CD** — `what-if` on pull requests, deploy to dev on
  merge to `main`, manual approval gate, then deploy to prod.
- **OIDC federated credentials** — GitHub Actions logs in to Azure with a
  short-lived token instead of a stored client secret (`azure/login`).
- **Environment promotion** — dev and prod are the same Bicep with
  different parameter files (`infra/environments/`), so what you tested
  in dev is exactly what goes to prod.
- **Validation gates** — the trigger is created stopped and only starts
  after a manual pipeline run succeeds, so a bad deploy never runs on a
  schedule.
- **Rollback** — redeploy a known-good commit, or delete the resource
  group and start over (see below).

## Architecture

```mermaid
flowchart TD
    PUSH["Push / PR to main"] --> CI["CI — Validate<br/>Bicep build + lint, JSON, Python, shell, YAML"]
    CI -->|PR| WHATIF["what-if (dev)<br/>shows what would change, changes nothing"]
    CI -->|merge to main| DEV["Deploy dev<br/>Bicep + ADF definitions + manual run"]
    DEV -->|green run| APPROVE["Manual approval<br/>prod environment, required reviewer"]
    APPROVE --> PROD["Deploy prod<br/>same Bicep, prod parameters + manual run"]
    DEV -.->|"OIDC, no secret"| AZ["Azure subscription<br/>rg-retail-etl-dev / rg-retail-etl-prod"]
    PROD -.->|"OIDC, no secret"| AZ
```

**Promotion flow, step by step:**

1. You open a pull request that touches Project 01 or this project.
   CI validates everything, and the `what-if` job prints exactly what
   would change in dev. Nothing is deployed.
2. You merge the PR. The `deploy-dev` job runs: it deploys the Bicep
   infrastructure, deploys the ADF definitions, triggers one manual
   pipeline run, waits for it to succeed, and only then starts the daily
   trigger.
3. The `deploy-prod` job waits for a human approval. Whoever you named
   as a required reviewer on the `prod` environment (Step 3 below) taps
   **Review deployments → Approve and deploy** in the Actions run.
4. Prod deploys with the same steps and the prod parameter file. If the
   manual run fails in either environment, the job fails and the trigger
   is never started.

## Prerequisites

- Project 01 completed (`01-adf-retail-etl/`) — this project deploys
  that code; it contains no infrastructure of its own.
- A GitHub repo with this code pushed (this repo).
- An Azure subscription you can create resources in, and permission to
  create an app registration in its Microsoft Entra tenant (the
  subscription Owner, or an app developer + a subscription admin to grant
  the role).
- `az` CLI installed and `az login` done (for the one-time setup and for
  local runs).

## One-time setup (about 15 minutes)

### Step 1 — Create the app registration and service principal

Run these once, from your laptop. Replace only the three `<...>`
placeholders — everything else is literal.

```bash
# 1. Create the app registration. Save the appId it prints.
APP_ID=$(az ad app create --display-name "github-actions-azure-de-projects" \
  --query appId -o tsv)
echo "App ID: $APP_ID"

# 2. Create the service principal for it.
az ad sp create --id "$APP_ID"

# 3. Let it deploy resources in your subscription.
#    Contributor at subscription scope is the simple option. Tighter:
#    create rg-retail-etl-dev and rg-retail-etl-prod first and grant
#    Contributor on each resource group instead.
az role assignment create --assignee "$APP_ID" --role Contributor \
  --scope /subscriptions/<subscription-id>

# 4. Find your tenant ID (you will need it in Step 4).
az account show --query tenantId -o tsv
```

### Step 2 — Add the federated credentials (one per environment)

GitHub's OIDC issuer mints a token whose `subject` names the repo and
the environment. Azure trusts it only if a federated credential with
that exact subject exists. Create one file per environment, then add it.

`dev-federated-credential.json`:

```json
{
  "name": "github-actions-dev",
  "issuer": "https://token.actions.githubusercontent.com",
  "subject": "repo:manuel-landry-cheumagou/azure-data-engineering-projects:environment:dev",
  "audiences": ["api://AzureADTokenExchange"]
}
```

`prod-federated-credential.json` — same file with `name` and `subject`
changed to `github-actions-prod` / `...:environment:prod`.

```bash
az ad app federated-credential create --id "$APP_ID" \
  --parameters @dev-federated-credential.json
az ad app federated-credential create --id "$APP_ID" \
  --parameters @prod-federated-credential.json
```

No client secret is created anywhere. If a secret ever appears in this
setup, stop — something went wrong.

### Step 3 — Create the GitHub Environments and the prod approval gate

1. Repo → **Settings → Environments → New environment** → name it `dev`.
   Repeat for `prod`.
2. On `prod` only: check **Required reviewers** and add yourself. This
   is the manual approval gate — nothing deploys to prod without your tap.
3. On each environment, add a variable (not a secret):
   - `RESOURCE_GROUP` = `rg-retail-etl-dev` on `dev`,
     `rg-retail-etl-prod` on `prod`.
   (Environment → **Add variable**.)

### Step 4 — Add the repository variables and the one secret

Repo → **Settings → Secrets and variables → Actions → Variables**:

| Variable | Value | Where it comes from |
|---|---|---|
| `AZURE_CLIENT_ID` | `<application-id>` | The appId printed in Step 1 |
| `AZURE_TENANT_ID` | `<tenant-id>` | `az account show --query tenantId -o tsv` |
| `AZURE_SUBSCRIPTION_ID` | `<subscription-id>` | `az account show --query id -o tsv` |

Repo → **Secrets and variables → Actions → Secrets** (a secret is
masked in logs; a variable is not — the password must be a secret):

| Secret | Value |
|---|---|
| `SQL_ADMIN_PASSWORD` | A strong password for the Azure SQL admin login. Same secret is used for dev and prod (different servers, same password). For separate passwords per environment, create `SQL_ADMIN_PASSWORD_DEV` / `SQL_ADMIN_PASSWORD_PROD` and point each job at its own — see `infra/README.md`. |

## How to use it

### Normal flow

1. Change something in `01-adf-retail-etl/` or `09-cicd-pipelines/`
   (or the workflows) and open a pull request. Watch CI go green and
   read the `what-if` output in the Actions run.
2. Merge. Dev deploys automatically; check the run log for the green
   manual pipeline run.
3. When the run pauses for approval, review the dev result, then approve
   prod. Prod deploys the same way.

### Test the same flow locally (no GitHub needed)

`scripts/deploy.sh` runs the exact steps the workflow runs, against
your own login:

```bash
# From the REPO ROOT. Preview only — changes nothing:
bash 09-cicd-pipelines/scripts/deploy.sh dev --what-if

# Deploy dev for real (prompts for the SQL admin password, hidden input):
bash 09-cicd-pipelines/scripts/deploy.sh dev

# Deploy prod for real:
bash 09-cicd-pipelines/scripts/deploy.sh prod
```

Or set the password in the shell instead of being prompted:
`SQL_ADMIN_PASSWORD='...' bash 09-cicd-pipelines/scripts/deploy.sh dev`.
Never put the password in a file.

### Deploy one environment by hand from GitHub

Actions → **CD — Deploy Project 01 (ADF ETL)** → **Run workflow** →
pick `dev` or `prod`. Picking `prod` still needs the environment
approval; picking `dev` skips the prod job.

## Verification

After a green run, check these in order:

1. **Actions run is green** — CI validate, what-if (PR) or deploy-dev,
   and deploy-prod all succeeded.
2. **Resources exist** — `az resource list -g rg-retail-etl-dev -o table`
   shows the storage account, SQL server + database, Key Vault, and Data
   Factory.
3. **The pipeline ran** — Azure portal → Data Factory → Monitor →
   Pipeline runs → `pl_retail_sales_daily` shows Succeeded.
4. **The data landed** — follow Project 01 Step 6
   (`01-adf-retail-etl/README.md`): row counts in `fact_sales` and the
   dims, and the reconciliation queries in
   `01-adf-retail-etl/sql/02-verify.sql`.
5. **The trigger is running** — Data Factory → Manage → Triggers →
   `trg_daily_0200utc` shows Started (it starts only after the green
   manual run).

## Rollback

- **Bad deploy, code is fine:** redeploy the last known-good commit.
  Actions → the CD workflow → **Run workflow** → pick the environment,
  or locally: `git checkout <good-commit> -- 01-adf-retail-etl/` then
  `bash 09-cicd-pipelines/scripts/deploy.sh <dev|prod>`. The Bicep
  deploy is Incremental, so it converges the resources back; the ADF
  deploy overwrites the definitions.
- **Bad data, infra is fine:** fix the data, re-run the pipeline from
  the portal (Monitor → Pipeline runs → Rerun) — no deploy needed.
- **Start over completely:** delete the resource group
  (`az group delete --name rg-retail-etl-dev --yes --no-wait`) and
  redeploy. The Bicep + ADF deploy recreates everything from scratch.

## Cost notes (approximate, East US, pay-as-you-go)

| What | ~Cost |
|---|---|
| GitHub Actions on a public repo | $0 (unlimited minutes for public repos) |
| The infrastructure this deploys (Project 01) | ~$6–8/month per environment while it exists: Azure SQL Basic ~$5 + ADF pennies |
| One full proof run (deploy dev + prod, capture, delete) | ~$1–2 |

This project adds no standing cost of its own. The bill is Project 01's
infrastructure, and only while the resource groups exist. See the repo
`COSTS.md` for the full portfolio table.

## Troubleshooting

- **`azure/login` fails with "AADSTS70021" or "federated credential not
  found":** the `subject` in the federated credential does not match
  the repo + environment exactly. It must be
  `repo:manuel-landry-cheumagou/azure-data-engineering-projects:environment:dev`
  (or `:environment:prod`). Re-create the credential with the exact
  string — a typo here is the most common failure.
- **`azure/login` fails with "No subscriptions found":** the service
  principal has no role assignment, or it was granted on the wrong
  subscription. Re-run Step 1.3 against the right subscription ID.
- **`arm-deploy` fails with "Deployment failed" and a SQL error:** the
  SQL admin password does not meet Azure's complexity rules (8+ chars,
  mixed case, digit, symbol) or the `SQL_ADMIN_PASSWORD` secret is
  empty. Update the secret and re-run.
- **ADF deploy fails with "Linked service not found":** the linked
  services must be created before the datasets — `deploy-adf.sh`
  already orders them. If you ran the steps by hand out of order,
  re-run the script; it is idempotent.
- **Pipeline run fails with a Key Vault / storage permission error:**
  the Bicep role assignments give the Data Factory managed identity
  access. If the Bicep deploy was skipped or failed, the ADF deploy
  succeeds but the run fails. Re-run the full deploy.
- **`arm-deploy` fails with "deploymentName is not a valid input":** the
  action version changed. Drop the `deploymentName:` line from the job
  and use the CLI equivalent instead (same deployment name, same
  parameters):
  `az deployment group create --resource-group $RG --name retail-etl-deploy --template-file 01-adf-retail-etl/infra/main.bicep --parameters @09-cicd-pipelines/infra/environments/dev.parameters.json --parameters sqlAdminPassword="$SQL_ADMIN_PASSWORD"`.
  The `deploy-adf.sh` step reads outputs by deployment name, so keep
  the name `retail-etl-deploy`.
- **`az bicep` commands fail in CI:** the `az bicep install` step
  covers it. If it still fails, the runner image changed — pin the
  Bicep version in the workflow (`az bicep install --version v0.39.26`).

## Cleanup

```bash
az group delete --name rg-retail-etl-dev --yes --no-wait
az group delete --name rg-retail-etl-prod --yes --no-wait
```

Deleting the resource groups stops all billing for what this project
deployed. The GitHub Environments, variables, and secret stay in place
for the next run; the app registration and federated credentials stay
too. To remove the Azure access entirely, delete the app registration:
`az ad app delete --id <application-id>`.

## What I did not test

No Azure subscription was available while building this, so **no
workflow in this project has run against a real subscription yet**:
the YAML was validated for syntax, the scripts pass `bash -n`, the
Bicep parameter files parse as JSON, and the steps mirror the
Project 01 guide that was itself verified locally — but the first real
run is the reader's (or Manuel's) deploy. If a step fails, that is a
bug in this guide: open an issue with the step and the error.

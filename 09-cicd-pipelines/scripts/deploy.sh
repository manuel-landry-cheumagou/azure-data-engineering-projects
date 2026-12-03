#!/usr/bin/env bash
# deploy.sh — Deploy Project 01 (ADF retail ETL) end to end from your laptop,
# using exactly the same steps the GitHub Actions CD workflow runs:
# Bicep build -> what-if (optional) -> deploy infra -> deploy ADF
# definitions -> manual pipeline run -> start the daily trigger.
# Run it from the REPO ROOT (it uses relative paths).
#
# Usage:
#   bash 09-cicd-pipelines/scripts/deploy.sh <dev|prod> [--what-if]
#
# The SQL admin password is never written to a file: set SQL_ADMIN_PASSWORD
# in your shell, or the script prompts for it (input hidden).
# Example: SQL_ADMIN_PASSWORD='...' bash 09-cicd-pipelines/scripts/deploy.sh dev

set -euo pipefail

ENV="${1:?usage: deploy.sh <dev|prod> [--what-if]}"
WHAT_IF="${2:-}"

if [[ "$ENV" != "dev" && "$ENV" != "prod" ]]; then
  echo "Environment must be dev or prod." >&2
  exit 1
fi

RG="rg-retail-etl-$ENV"
PARAMS_FILE="09-cicd-pipelines/infra/environments/$ENV.parameters.json"
BICEP_FILE="01-adf-retail-etl/infra/main.bicep"

command -v az >/dev/null || { echo "az CLI not found — install it and run 'az login' first." >&2; exit 1; }
command -v jq >/dev/null || { echo "jq not found — install it first (apt install jq / brew install jq)." >&2; exit 1; }
az account show > /dev/null || { echo "Not logged in to Azure — run 'az login' first." >&2; exit 1; }

echo "== Environment: $ENV (resource group $RG)"

echo "== Bicep build"
az bicep build --file "$BICEP_FILE" --stdout > /dev/null
echo "Bicep OK."

az group create --name "$RG" --location eastus > /dev/null

# SQL admin password: from the environment, or prompt (hidden input).
if [[ -z "${SQL_ADMIN_PASSWORD:-}" ]]; then
  read -rsp "SQL admin password (hidden input): " SQL_ADMIN_PASSWORD
  echo
fi

if [[ "$WHAT_IF" == "--what-if" ]]; then
  echo "== What-if (no changes made)"
  az deployment group what-if \
    --resource-group "$RG" \
    --template-file "$BICEP_FILE" \
    --parameters "@$PARAMS_FILE" \
    --parameters sqlAdminPassword="$SQL_ADMIN_PASSWORD"
  exit 0
fi

echo "== Deploy infrastructure (Bicep)"
az deployment group create \
  --resource-group "$RG" \
  --name retail-etl-deploy \
  --template-file "$BICEP_FILE" \
  --parameters "@$PARAMS_FILE" \
  --parameters sqlAdminPassword="$SQL_ADMIN_PASSWORD" \
  --query properties.provisioningState -o tsv

echo "== Deploy ADF definitions"
bash 09-cicd-pipelines/scripts/deploy-adf.sh "$RG" retail-etl-deploy

ADF=$(az deployment group show --resource-group "$RG" --name retail-etl-deploy \
  --query properties.outputs.dataFactoryName.value -o tsv)

echo "== Manual pipeline run (proves the deploy before the schedule starts)"
bash 09-cicd-pipelines/scripts/run-pipeline.sh "$RG" "$ADF" pl_retail_sales_daily

echo "== Start the daily trigger (only now that the manual run is green)"
az datafactory trigger start \
  --resource-group "$RG" --factory-name "$ADF" --name trg_daily_0200utc

echo "Done. $ENV is live: Data Factory $ADF, daily trigger running."
echo "Verify with Project 01 Step 6 (01-adf-retail-etl/README.md), then clean up with:"
echo "  az group delete --name $RG --yes --no-wait"

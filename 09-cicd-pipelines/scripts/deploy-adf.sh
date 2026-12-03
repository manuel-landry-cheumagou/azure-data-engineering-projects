#!/usr/bin/env bash
# deploy-adf.sh — Deploy the Project 01 ADF definitions (linked services,
# datasets, pipeline, trigger) into the Data Factory created by the Bicep
# deployment. Used by the GitHub Actions CD workflow and by deploy.sh.
#
# Resource names come from the Bicep deployment outputs, so nothing is
# hardcoded here. The JSON files are copied to a temp directory before
# the placeholders are replaced, so the committed files are never modified.
#
# Usage: bash scripts/deploy-adf.sh <resource-group> <deployment-name>

set -euo pipefail

RG="${1:?usage: deploy-adf.sh <resource-group> <deployment-name>}"
DEPLOYMENT="${2:?usage: deploy-adf.sh <resource-group> <deployment-name>}"

command -v az >/dev/null || { echo "az CLI not found — install it first." >&2; exit 1; }
command -v jq >/dev/null || { echo "jq not found — install it first (apt install jq / brew install jq)." >&2; exit 1; }

# --- Read the resource names from the Bicep deployment outputs. ---
ADF=$(az deployment group show --resource-group "$RG" --name "$DEPLOYMENT" \
  --query properties.outputs.dataFactoryName.value -o tsv)
STORAGE=$(az deployment group show --resource-group "$RG" --name "$DEPLOYMENT" \
  --query properties.outputs.storageAccountName.value -o tsv)
VAULT=$(az deployment group show --resource-group "$RG" --name "$DEPLOYMENT" \
  --query properties.outputs.keyVaultName.value -o tsv)

echo "Data Factory: $ADF | Storage: $STORAGE | Key Vault: $VAULT"

# --- Work on a copy so the placeholders in the repo stay placeholders. ---
WORKDIR=$(mktemp -d)
trap 'rm -rf "$WORKDIR"' EXIT
cp -r 01-adf-retail-etl/adf "$WORKDIR/adf"
sed -i "s/<storage-account-name>/$STORAGE/g" "$WORKDIR/adf/linkedServices/ls_adls2.json"
sed -i "s/<key-vault-name>/$VAULT/g" "$WORKDIR/adf/linkedServices/ls_keyvault.json"

# --- Linked services first (datasets and pipelines reference them). ---
for f in "$WORKDIR"/adf/linkedServices/*.json; do
  NAME=$(jq -r .name "$f")
  jq .properties "$f" > "$WORKDIR/ls.json"
  echo "Linked service: $NAME"
  az resource create --resource-group "$RG" \
    --resource-type Microsoft.DataFactory/factories/linkedservices \
    --name "$ADF/$NAME" --properties @"$WORKDIR/ls.json" > /dev/null
done

# --- Datasets. ---
for f in "$WORKDIR"/adf/datasets/*.json; do
  NAME=$(jq -r .name "$f")
  jq .properties "$f" > "$WORKDIR/ds.json"
  echo "Dataset: $NAME"
  az resource create --resource-group "$RG" \
    --resource-type Microsoft.DataFactory/factories/datasets \
    --name "$ADF/$NAME" --properties @"$WORKDIR/ds.json" > /dev/null
done

# --- Pipeline. ---
jq .properties "$WORKDIR/adf/pipelines/pl_retail_sales_daily.json" > "$WORKDIR/pl.json"
echo "Pipeline: pl_retail_sales_daily"
az resource create --resource-group "$RG" \
  --resource-type Microsoft.DataFactory/factories/pipelines \
  --name "$ADF/pl_retail_sales_daily" --properties @"$WORKDIR/pl.json" > /dev/null

# --- Trigger. Created stopped on purpose: start it only after a green
# manual run (run-pipeline.sh), so a bad deploy never runs on a schedule.
jq .properties "$WORKDIR/adf/triggers/trg_daily_0200utc.json" > "$WORKDIR/tr.json"
echo "Trigger: trg_daily_0200utc (created stopped)"
az resource create --resource-group "$RG" \
  --resource-type Microsoft.DataFactory/factories/triggers \
  --name "$ADF/trg_daily_0200utc" --properties @"$WORKDIR/tr.json" > /dev/null

echo "ADF definitions deployed to $ADF."

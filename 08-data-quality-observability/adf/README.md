# Deploying the ADF definitions from the command line

The JSON files in this folder are exactly what Data Factory exports.
If you followed **Option A** in the project README (the ADF portal UX),
you don't need this file. This is **Option B**: deploy the same
definitions with the Azure CLI, useful when you redeploy or automate.

The linked services and the nine datasets are the same definitions as
Project 01 (same lake, same staging tables), plus one extra dataset,
`ds_quarantine_orders` (the `dq.dq_quarantine` table). The pipeline is
`pl_retail_quality_daily`: Project 01's load, then the quality checks,
then the quarantine step on the failure path.

## Prerequisites

- The Bicep infrastructure is deployed (Step 1 of the project README),
  so the Data Factory, storage account, Key Vault, and SQL database exist.
- Project 01's SQL scripts have been run (Step 2), so the staging and
  gold tables exist, and this project's `sql/` scripts have been run
  (Step 3), so the `dq` schema and the check procedures exist.
- `jq` installed (`sudo apt install jq` on Debian/Ubuntu, `brew install jq` on macOS).
- You are logged in: `az login`.

## Step 1 — Replace the placeholders

Two values in the JSON files depend on your deployment:

```bash
cd 08-data-quality-observability/adf
STORAGE=<storageAccountName>   # from the Bicep outputs
VAULT=<keyVaultName>           # from the Bicep outputs

sed -i "s/<storage-account-name>/$STORAGE/g" linkedServices/ls_adls2.json
sed -i "s/<key-vault-name>/$VAULT/g" linkedServices/ls_keyvault.json
```

## Step 2 — Create the resources

Linked services first (datasets and pipelines reference them), then
datasets, then the pipeline, then the trigger. The `--properties` flag
takes the `properties` object out of each file:

```bash
RG=rg-data-quality-dev
ADF=<dataFactoryName>          # from the Bicep outputs

# Linked services
for f in linkedServices/*.json; do
  NAME=$(jq -r .name "$f")
  az datafactory linked-service create --resource-group "$RG" \
    --factory-name "$ADF" --name "$NAME" \
    --properties "$(jq -c .properties "$f")"
done

# Datasets
for f in datasets/*.json; do
  NAME=$(jq -r .name "$f")
  az datafactory dataset create --resource-group "$RG" \
    --factory-name "$ADF" --name "$NAME" \
    --properties "$(jq -c .properties "$f")"
done

# Pipeline
az datafactory pipeline create --resource-group "$RG" \
  --factory-name "$ADF" --name pl_retail_quality_daily \
  --properties "$(jq -c .properties pipelines/pl_retail_quality_daily.json)"

# Trigger (leave it stopped until a manual run is green — see README Step 8)
az datafactory trigger create --resource-group "$RG" \
  --factory-name "$ADF" --name trg_daily_0230utc \
  --properties "$(jq -c .properties triggers/trg_daily_0230utc.json)"
```

## Step 3 — Run the pipeline once

```bash
az datafactory pipeline create-run --resource-group "$RG" \
  --factory-name "$ADF" --name pl_retail_quality_daily
```

Watch the run in the portal (Monitor): all 9 activities should succeed
on clean data. On faulty data, `Run_Quality_Checks` fails, the pipeline
takes the failure path, and `Quarantine_Bad_Rows` runs instead — that is
the pipeline working as designed, not a bug (see README Step 7).

# Deploying the ADF definitions from the command line

The JSON files in this folder are exactly what Data Factory exports.
If you followed **Option A** in the project README (the ADF portal UX),
you don't need this file. This is **Option B**: deploy the same
definitions with the Azure CLI, useful when you redeploy or automate.

## Prerequisites

- The Bicep infrastructure is deployed (Step 1 of the project README),
  so the Data Factory, storage account, Key Vault, and SQL database exist.
- `jq` installed (`sudo apt install jq` on Debian/Ubuntu, `brew install jq` on macOS).
- You are logged in: `az login`.

## Step 1 — Replace the placeholders

Two values in the JSON files depend on your deployment:

```bash
cd 01-adf-retail-etl/adf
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
RG=rg-retail-etl-dev
ADF=<dataFactoryName>          # from the Bicep outputs

# Linked services
for f in linkedServices/*.json; do
  NAME=$(jq -r .name "$f")
  jq .properties "$f" > /tmp/ls.json
  az resource create --resource-group $RG \
    --resource-type Microsoft.DataFactory/factories/linkedservices \
    --name "$ADF/$NAME" --properties @/tmp/ls.json
done

# Datasets
for f in datasets/*.json; do
  NAME=$(jq -r .name "$f")
  jq .properties "$f" > /tmp/ds.json
  az resource create --resource-group $RG \
    --resource-type Microsoft.DataFactory/factories/datasets \
    --name "$ADF/$NAME" --properties @/tmp/ds.json
done

# Pipeline
jq .properties pipelines/pl_retail_sales_daily.json > /tmp/pl.json
az resource create --resource-group $RG \
  --resource-type Microsoft.DataFactory/factories/pipelines \
  --name "$ADF/pl_retail_sales_daily" --properties @/tmp/pl.json

# Trigger (created stopped; start it from the portal after a green manual run)
jq .properties triggers/trg_daily_0200utc.json > /tmp/tr.json
az resource create --resource-group $RG \
  --resource-type Microsoft.DataFactory/factories/triggers \
  --name "$ADF/trg_daily_0200utc" --properties @/tmp/tr.json
```

## Step 3 — Run it

Trigger a manual run to prove it works before starting the schedule:

```bash
az datafactory pipeline create-run --resource-group $RG \
  --factory-name $ADF --name pl_retail_sales_daily
```

Then follow Step 6 in the project README to verify the load, and
Step 7 to start the daily trigger.

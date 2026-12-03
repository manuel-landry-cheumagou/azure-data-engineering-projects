#!/usr/bin/env bash
# run-pipeline.sh — Trigger a manual ADF pipeline run and wait for it.
# Used by the GitHub Actions CD workflow and by deploy.sh.
# Polls the run status every 10 seconds for up to 10 minutes.
# Exits 0 on Succeeded, non-zero on Failed/Cancelled/timeout.
#
# Usage: bash scripts/run-pipeline.sh <resource-group> <factory-name> <pipeline-name>

set -euo pipefail

RG="${1:?usage: run-pipeline.sh <resource-group> <factory-name> <pipeline-name>}"
ADF="${2:?usage: run-pipeline.sh <resource-group> <factory-name> <pipeline-name>}"
PIPELINE="${3:?usage: run-pipeline.sh <resource-group> <factory-name> <pipeline-name>}"

RUN_ID=$(az datafactory pipeline create-run \
  --resource-group "$RG" --factory-name "$ADF" --name "$PIPELINE" \
  --query runId -o tsv)
echo "Pipeline run started: $RUN_ID"

for _ in $(seq 1 60); do
  STATUS=$(az datafactory pipeline-run show \
    --resource-group "$RG" --factory-name "$ADF" --run-id "$RUN_ID" \
    --query status -o tsv)
  echo "  status: $STATUS"
  case "$STATUS" in
    Succeeded)
      echo "Pipeline run succeeded."
      exit 0
      ;;
    Failed | Cancelled)
      echo "Pipeline run $STATUS — see the run in the Azure portal: Data Factory $ADF > Monitor > Pipeline runs > $RUN_ID" >&2
      exit 1
      ;;
  esac
  sleep 10
done

echo "Timed out after 10 minutes waiting for run $RUN_ID." >&2
exit 1

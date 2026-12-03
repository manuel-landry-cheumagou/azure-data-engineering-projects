# Project 04 — Real-time Streaming with Event Hubs + Databricks Structured Streaming

Stream live retail order events through Azure Event Hubs into a
Bronze → Silver → Gold lakehouse with Structured Streaming — the same
retail sales flow as Projects 01 and 02, rebuilt for data that never
stops arriving. A Python producer simulates the live feed; three
notebooks consume it in near real time.

## What this project proves

- **Azure Event Hubs** — a real event stream: producer sends JSON
  order events, the notebooks consume them with a consumer group.
- **Structured Streaming** — `readStream` / `writeStream`, micro-batch
  triggers (`processingTime` and `availableNow`), checkpoints that make
  a restart resume instead of replay.
- **Streaming Bronze** — raw events kept exactly as received, with
  Event Hubs metadata (partition, offset, enqueued time) as audit
  columns.
- **Streaming Silver** — watermarking (10 minutes on event time),
  `dropDuplicates` on `order_id`, and a `foreachBatch` that validates
  each micro-batch and splits clean orders from quarantined ones.
- **Streaming Gold** — windowed aggregates (revenue per minute and per
  hour, append mode) plus a running top-products table maintained with
  `foreachBatch` + MERGE.
- **Exactly-once, in practice** — Delta + checkpoints + `foreachBatch`
  gives effectively-once processing: a restart replays from the last
  committed micro-batch, never from scratch.
- **Late data, handled on purpose** — the watermark defines what
  "late" means (10 minutes), and late events are dropped from the
  Gold aggregates while still existing in Bronze and Silver.
- **Key Vault-backed secret scope** — both secrets (storage key and
  Event Hubs connection string) are read from Key Vault; no secret
  ever appears in a notebook, a file, or a deployment output.
- **Infrastructure as code** — Event Hubs, ADLS Gen2, Databricks, and
  Key Vault all deploy with Bicep.

## Architecture

```mermaid
flowchart LR
    PROD["producer/produce_events.py\nlive order events (JSON)"] --> EH["Event Hubs\nnamespace + hub 'orders'\n4 partitions, Basic"]
    EH --> NB1["Notebook 01\nstream Bronze"]
    NB1 --> BRZ["ADLS Gen2\nbronze/ (Delta)"]
    BRZ --> NB2["Notebook 02\nstream Silver"]
    NB2 --> SLV["ADLS Gen2\nsilver/ (Delta)"]
    SLV --> NB3["Notebook 03\nstream Gold"]
    NB3 --> GOLD["ADLS Gen2\ngold/ (Delta)"]
    NB2 --> Q["silver/quarantine\nbad events + reason"]
    NB3 --> WM["Watermarks\n10 min, event time"]
    CK["ADLS Gen2\ncheckpoints/\none folder per query"] -.-> NB1
    CK -.-> NB2
    CK -.-> NB3
    KV["Azure Key Vault\nadls-account-key\n+ eventhubs-connection-string"] -.-> NB1
    KV -.-> NB2
    KV -.-> NB3
    REF["producer --reference-dir\nproducts.csv, customers.csv"] --> LAND["ADLS Gen2\nlanding/reference/"]
    LAND --> NB2
```

**Data flow, step by step:**

1. The producer generates order events (same catalog and customers as
   Projects 01–02) and sends them to the `orders` event hub at a
   steady rate — or prints them in dry-run mode, so you can review the
   event shape without any Azure resources.
2. **Notebook 01** reads the hub with Structured Streaming
   (consumer group `$Default`), parses each JSON body with an explicit
   schema, adds audit columns (partition, offset, enqueued time), and
   appends to the Bronze Delta table. A checkpoint records the last
   committed offset.
3. **Notebook 02** streams Bronze, watermarks `order_timestamp` by
   10 minutes, deduplicates on `order_id`, and hands each micro-batch
   to `foreachBatch`: clean orders append to Silver, bad ones go to
   quarantine with a reason. Dimensions (products, customers) are
   MERGEd once from the static reference CSVs before the stream starts.
4. **Notebook 03** streams Silver into three Gold tables: revenue per
   1-minute window and per 1-hour window (append mode — a window is
   emitted when the watermark passes it), and a running top-products
   table (upserted with MERGE in `foreachBatch`).
5. The `sql/` files verify each layer: Bronze counts and lag, Silver
   dedupe and quarantine, Gold reconciliation against Silver.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
  (for the secret scope in Step 2) — or do Step 2 in the workspace UI.
- Python 3.10+ (standard library only for the producer's dry-run mode;
  live mode needs `pip install azure-eventhub`).
- About 45 minutes the first time (most of it is the workspace and
  cluster starting).

## Project layout

```text
04-eventhubs-streaming/
├── README.md                 # this file
├── .gitignore
├── infra/
│   ├── main.bicep            # wires the modules together
│   ├── main.parameters.json  # non-secret parameters (edit the values)
│   └── modules/
│       ├── storage.bicep     # ADLS Gen2 + landing/bronze/silver/gold/checkpoints
│       ├── eventhubs.bicep   # Event Hubs namespace + hub + SAS rule
│       ├── databricks.bicep  # Databricks workspace (Premium tier)
│       └── keyvault.bicep    # Key Vault + 2 secrets (storage key, EH connection string)
├── notebooks/
│   ├── 01_stream_bronze.py   # Event Hubs -> Bronze Delta (streaming)
│   ├── 02_stream_silver.py   # Bronze -> Silver clean + quarantine (foreachBatch)
│   └── 03_stream_gold.py     # Silver -> Gold aggregates (windowed + MERGE)
├── producer/
│   └── produce_events.py     # simulates the live order stream (+ reference data)
└── sql/
    ├── 00-verify-streaming.sql     # Bronze counts, lag, events per minute
    ├── 01-verify-silver-stream.sql # dedupe, quarantine, orphan checks
    └── 02-verify-gold-stream.sql   # Gold reconciliation + sample report queries
```

## Step 1 — Deploy the infrastructure

1. Open a terminal in this project folder.
2. Edit `infra/main.parameters.json` and set:
   - `environment`: `dev` (or any short lowercase name).
   - `location`: your region, e.g. `eastus`.
   - `databricksSku`: `premium` (the default — Standard was retired Oct 1, 2026; Premium is also needed for Unity Catalog, which this project does not use).
   - `eventHubPartitions`: `4` (the default — one per cluster core on
     a single-node DS3_v2; raise it only if you scale the cluster).
   - `eventHubRetentionDays`: `1` (the default; Basic allows 1–7).
   - There is no password to set — the only secrets are the storage
     account key and the Event Hubs connection string, which Bicep
     reads from the resources and writes straight into Key Vault.
3. Create a resource group (replace `rg-streaming-dev` if you like):

```bash
az group create --name rg-streaming-dev --location eastus
```

4. Deploy:

```bash
az deployment group create \
  --resource-group rg-streaming-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json
```

5. When the deployment finishes, note the outputs:
   `storageAccountName`, `eventHubNamespaceName`, `eventHubName`,
   `databricksWorkspaceName`, `databricksWorkspaceUrl`, `keyVaultName`,
   `keyVaultUri`. You can also list them with:

```bash
az deployment group show \
  --resource-group rg-streaming-dev \
  --name main \
  --query properties.outputs
```

## Step 2 — Create the Key Vault-backed secret scope

The notebooks read both secrets with
`dbutils.secrets.get(scope="streaming-kv", key="...")`. That scope has
to exist in the workspace and point at the Key Vault from Step 1. Two
ways:

**Option A — Databricks CLI (fastest):**

```bash
# Log in once (opens a browser for Azure AD sign-in):
databricks configure

# Create the scope (replace the vault URI and resource ID with your own):
databricks secrets create-scope \
  --scope streaming-kv \
  --scope-backend-type AZURE_KEYVAULT \
  --resource-id /subscriptions/<subscription-id>/resourceGroups/rg-streaming-dev/providers/Microsoft.KeyVault/vaults/<keyVaultName> \
  --dns-name https://<keyVaultName>.vault.azure.net/
```

Find the vault resource ID with:
`az keyvault show --name <keyVaultName> --query id -o tsv`.
The DNS name is the `keyVaultUri` output from Step 1.

**Option B — Workspace UI:**

Open the workspace URL from Step 1 → click your username (top right)
→ **Settings** → **Secrets** → **Create secret scope** → name it
`streaming-kv`, backend **Azure Key Vault**, paste the same resource
ID and DNS name.

Verify it worked: in a notebook, run
`dbutils.secrets.get(scope="streaming-kv", key="eventhubs-connection-string")`
— it should return a value (Databricks redacts it in the output).
If it errors, the scope name, vault URI, or resource ID is wrong.

## Step 3 — Create the cluster and install the Event Hubs connector

1. In the workspace, go to **Compute** → **Create compute**.
2. Settings that matter for this project:
   - **Single node** (tick the box) — this workload does not need a
     multi-node cluster, and single-node is much cheaper.
   - **Runtime 14.3 LTS** (Spark 3.5, Scala 2.12) or newer LTS.
   - **Node type Standard_DS3_v2** (4 cores, 14 GB).
   - **Auto-terminate after 30 minutes** of inactivity.
   - Leave everything else at the defaults.
3. Install the Event Hubs Spark connector on the cluster — the
   notebooks cannot read Event Hubs without it:
   - Compute → your cluster → **Libraries** → **Install new** →
     **Maven** → Coordinates:
     `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22` →
     **Install**. (Version 2.3.22 is the release for Spark 3.5; if you
     use a newer runtime, check the connector's releases for the
     matching version.)
   - Wait for the library status to show **Installed**, then restart
     the cluster if it was already running.
4. Stop the cluster when you are done for the day — Databricks bills
   per second while it runs, and an idle running cluster is the most
   common surprise bill in this project.

## Step 4 — Generate the reference data and upload it

The stream carries orders only. Products and customers are slow-moving
dimensions, so the producer writes them as static CSVs that notebook
02 loads once:

```bash
cd producer
python3 produce_events.py --events 1 --reference-dir ./reference
```

This writes `./reference/products.csv` (50 products) and
`./reference/customers.csv` (200 customers). The data is entirely
synthetic — fake names, fake emails, random amounts. Use `--help` for
options (event count, rate, seed).

Upload both files to the `landing/reference/` folder:

```bash
# from the producer folder; replace <storageAccountName> with the
# output from Step 1
az storage blob upload-batch \
  --account-name <storageAccountName> \
  --destination landing/reference \
  --source ./reference \
  --auth-mode login
```

If you prefer the portal: Storage account → Containers → `landing` →
create a folder named `reference` → Upload, and select the two CSVs
into it.

## Step 5 — Dry-run the producer (no Azure needed)

Before anything live, look at the events:

```bash
cd producer
python3 produce_events.py --events 5
```

Each line is one JSON order event: `event_id`, `event_type`
(`order_placed`), `order_id`, `customer_id`, `product_id`,
`product_name`, `category`, `quantity`, `unit_price`,
`total_amount`, `order_timestamp` (ISO 8601 UTC). Check that
`total_amount` equals `quantity * unit_price` — the notebooks enforce
exactly that rule in Silver.

## Step 6 — Start the stream: producer + notebooks

1. In the workspace, import the three `.py` files from `notebooks/`
   (Workspace → **Import**, one at a time, keeping their file names)
   and attach them to the cluster from Step 3.
2. **Notebook 01 first.** Set the widgets:
   - `storage_account`: your storage account name from Step 1.
   - `eventhub_namespace`: your namespace name from Step 1.
   - `event_hub_name`: `orders`.
   - `run_mode`: `continuous`.
   - `trigger_interval`: `30 seconds`.
   - `starting_position`: `earliest` (replays everything sent so far
     — right for the first run; use `latest` later if you only want
     new events).
   Then **Run All**. The query keeps running — leave the notebook open
   on the Streaming tab and watch micro-batches arrive.
3. **Start the producer in live mode** (new terminal, from the
   `producer/` folder). Get the connection string from the portal
   (Event Hubs namespace → **Shared access policies** →
   `streaming-send-listen` → **Connection string–primary key**) or
   from Key Vault — and prefer the environment variable so the secret
   never lands in your shell history:

```bash
export EVENTHUB_CONNECTION_STRING='<paste it here>'
python3 produce_events.py --events 300 --rate 5 --live
```

   This sends 300 events at ~5/second (about a minute of live feed).
   For a continuous stream, run it in a loop:

```bash
while true; do
  python3 produce_events.py --events 300 --rate 5 --live --id-offset $((RANDOM * 1000))
done
```

   The `--id-offset` keeps order IDs unique across loop iterations.
   Stop the loop with Ctrl+C when you have seen enough.
4. **Notebook 02 next** (widget: `storage_account`, trigger
   `30 seconds`). It MERGEs the dimensions first, then starts its
   own streaming query. Expected: `orders_clean_stream` grows with
   the producer, `quarantine_orders_stream` stays at 0 rows.
5. **Notebook 03 last** (same widgets). Three queries start: revenue
   per minute, revenue per hour, top products. `gold_top_products`
   moves every micro-batch; the minute/hour windows appear as the
   watermark closes them (see "What to learn next" below).
6. Verify each layer with the `sql/` files: paste them into a SQL
   notebook (or `%sql` cells) and check the results against the
   expectations written at the top of each file.

## Step 7 — Try the failure modes (this is where the learning is)

- **A bad event:** send one order with a negative quantity by hand
  (any JSON sender works — even the Event Hubs portal's test blade,
  or a one-liner with the SDK). It should appear in
  `quarantine_orders_stream` with reason `quantity_not_positive`,
  and nowhere else.
- **A duplicate:** run the producer twice with the same `--seed` and
  no `--id-offset`. The second run's events have the same `order_id`s;
  Silver's `dropDuplicates` removes them, and the fact count does not
  change.
- **A late event:** send an event whose `order_timestamp` is 30
  minutes old. It lands in Bronze and Silver, but the Gold windowed
  aggregates skip it (watermark: 10 minutes) — check
  `gold_revenue_per_minute` for that minute and confirm it is absent.
- **A restart:** stop notebook 01's query, send 50 more events, then
  restart the notebook. It resumes from the checkpoint — the 50 new
  events arrive, and nothing is double-counted. (Delete the checkpoint
  folder and it replays from `starting_position` instead — that is the
  difference a checkpoint makes.)

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Cost |
|---|---|---|
| Event Hubs namespace | Basic, 1 throughput unit | ~$11 / month + a few cents per million events |
| Databricks workspace | Premium | $0 (no workspace charge) |
| Databricks cluster | Single node, Standard_DS3_v2 | ~$1.10 / hour **while running** (Premium all-purpose: ~1.5 DBU × $0.55 + VM) |
| Storage account (ADLS Gen2) | Standard, hot | < $1 / month for this data volume |
| Key Vault | Standard | < $1 / month |
| **Total** | | **~$12–15 / month with the namespace up; a few dollars for a single demo session if you delete the resource group right after** |

The cluster is the only per-hour cost and it bills per second. Stop it
when you finish a session (Compute → your cluster → Terminate).
The Event Hubs namespace bills while it exists even if nothing is
sent, so delete the resource group when the demo is done — that is the
cheapest way to keep this project near-free.

## Troubleshooting

- **`ClassNotFoundException: eventhubs` / `Failed to find data source: eventhubs`:**
  the connector library from Step 3 is missing or the cluster was not
  restarted after installing it. Check Compute → your cluster →
  Libraries — status must be **Installed**.
- **`Secret scope "streaming-kv" does not exist`:** Step 2 was
  skipped or the scope name is misspelled. Create it exactly as
  `streaming-kv` and retry.
- **403 on the storage account from a notebook:** the secret scope is
  reading the wrong vault, or a secret is missing. Check the vault in
  the portal — `adls-account-key` and `eventhubs-connection-string`
  should both have been created by the Bicep deploy.
- **Notebook 01 shows no rows and no micro-batches:** the producer is
  not sending (check its terminal output), or `starting_position` is
  `latest` and the events were sent before the query started. Stop the
  query, delete the checkpoint folder `checkpoints/bronze_orders_stream`,
  and restart with `earliest`.
- **Notebook 01 fails with an authorization error:** the connection
  string is wrong (namespace-level instead of hub-level, or from a
  different namespace). The secret must be the `streaming-send-listen`
  rule's connection string for the `orders` hub.
- **`orders_clean_stream` has fewer rows than Bronze:** orders whose
  product or customer is missing from the Silver dims are quarantined
  by design. Did Step 4 upload the reference CSVs to
  `landing/reference/`? Check `quarantine_orders_stream` for the
  reasons (`unknown_product` / `unknown_customer`).
- **`gold_revenue_per_minute` is empty while top products moves:**
  normal. Minute windows only appear after the 10-minute watermark
  passes them. Wait ~10 minutes after the first events, or watch
  `gold_top_products` for live movement instead.
- **Notebook 03's MERGE fails with a schema error:** the Gold table
  was created by an earlier run with different columns. Drop the
  table (`DROP TABLE retail_streaming.gold_top_products`) and the
  checkpoint folder `checkpoints/gold_top_products`, then restart.
- **Cluster fails to start:** the default single-node settings work in
  most regions; if the node type is unavailable in your region, pick
  Standard_DS3_v2's nearest equivalent (any 4-core DS-series node).

## Cleanup (important — stops the billing)

```bash
az group delete --name rg-streaming-dev --yes --no-wait
```

This deletes the Event Hubs namespace, storage account, Databricks
workspace, and Key Vault in one step. Stop the three streaming queries
first (Streaming tab → stop each query) and terminate the cluster, so
no DBUs accrue while the delete runs. The generated files on your
machine are unaffected.

## What was NOT tested live

This project was built and verified on a machine with **no Azure
subscription**: the Bicep compiles clean, the notebooks compile, the
producer runs in dry-run mode and prints valid JSON, and the SQL was
carefully reviewed — but no notebook has ever run against a real
Event Hubs namespace or Databricks workspace. The first real run is
yours, following Steps 1–6 above. If a step fails as written, that is
a bug in the guide: note the step and the error message.

## What to learn next

- **Project 03** (dbt on Databricks) rebuilds the same retail flow as
  dbt models with tests and docs on top of the lakehouse — compare
  notebook transformations with dbt's versioned, tested models.
- **Project 05** (Synapse warehouse) takes the Gold layer into a
  dedicated SQL pool, so the same data can be queried with plain T-SQL
  and served to Power BI without Spark.
- **Project 08** (data quality & observability) turns the quarantine
  rules from notebook 02 into a monitored quality framework with
  alerts — so a bad event pages someone instead of sitting in a table.

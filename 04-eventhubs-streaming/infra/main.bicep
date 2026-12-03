// main.bicep — Real-time streaming (Project 04)
// Deploys: Event Hubs namespace + event hub, ADLS Gen2 storage
// (landing/bronze/silver/gold/checkpoints), Azure Databricks workspace
// (Standard), Key Vault holding the storage account key and the Event
// Hubs connection string as secrets.
// The Databricks notebooks read both secrets from Key Vault through a
// Key Vault-backed secret scope (created in the workspace, see README
// Step 2). No secrets are stored in this repo and no password is needed
// for this project: the only secrets are read from the resources at
// deploy time and written straight into the vault.

@description('Short environment name, e.g. dev, test, prod. Used in resource names.')
@minLength(2)
@maxLength(8)
param environment string = 'dev'

@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('Databricks pricing tier. Premium is required for new workspaces (Standard was retired Oct 1, 2026); Premium is also required for Unity Catalog, which this project does not use.')
@allowed([
  'standard'
  'premium'
])
param databricksSku string = 'premium'

@description('Event Hubs partitions (parallelism). Basic tier allows up to 32.')
@minValue(1)
@maxValue(32)
param eventHubPartitions int = 4

@description('Event Hubs message retention in days. Basic tier: 1-7.')
@minValue(1)
@maxValue(7)
param eventHubRetentionDays int = 1

var namePrefix = 'streaming-${environment}'

// Storage account and Key Vault names: 3-24 chars, lowercase letters and
// numbers only, globally unique. uniqueString() keeps them stable per
// resource group.
var storageAccountName = 'st${uniqueString(resourceGroup().id)}'
var keyVaultName = 'kv-${uniqueString(resourceGroup().id)}'
var databricksWorkspaceName = 'dbw-${namePrefix}'
var eventHubNamespaceName = 'ehn-${namePrefix}'
var eventHubName = 'orders'

module storage './modules/storage.bicep' = {
  name: 'storage'
  params: {
    location: location
    storageAccountName: storageAccountName
  }
}

module eventHubs './modules/eventhubs.bicep' = {
  name: 'eventhubs'
  params: {
    location: location
    namespaceName: eventHubNamespaceName
    eventHubName: eventHubName
    partitionCount: eventHubPartitions
    retentionInDays: eventHubRetentionDays
  }
}

// Existing references to resources created by the modules above, used
// only to read their keys for the Key Vault secrets. The keys are passed
// as parameters (not module outputs) so they never appear in deployment
// outputs.
resource storageAccount 'Microsoft.Storage/storageAccounts@2023-01-01' existing = {
  name: storageAccountName
}

resource streamingRule 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2024-01-01' existing = {
  name: '${eventHubNamespaceName}/${eventHubName}/streaming-send-listen'
}

module keyVault './modules/keyvault.bicep' = {
  name: 'keyvault'
  // The secrets can only be read after the storage account and the
  // event hub exist — the explicit dependsOn makes that ordering hold
  // (listKeys on an existing resource creates no dependency by itself).
  dependsOn: [
    storage
    eventHubs
  ]
  params: {
    location: location
    keyVaultName: keyVaultName
    storageAccountKey: storageAccount.listKeys().keys[0].value
    eventHubConnectionString: streamingRule.listKeys().primaryConnectionString
  }
}

module databricks './modules/databricks.bicep' = {
  name: 'databricks'
  params: {
    location: location
    workspaceName: databricksWorkspaceName
    skuName: databricksSku
  }
}

@description('Name of the ADLS Gen2 storage account.')
output storageAccountName string = storage.outputs.storageAccountName
@description('DFS endpoint of the storage account (the abfss:// base for notebooks).')
output dfsEndpoint string = storage.outputs.dfsEndpoint
@description('Name of the Event Hubs namespace.')
output eventHubNamespaceName string = eventHubs.outputs.namespaceName
@description('Name of the event hub the producer sends to.')
output eventHubName string = eventHubs.outputs.eventHubName
@description('Name of the Databricks workspace.')
output databricksWorkspaceName string = databricks.outputs.workspaceName
@description('URL of the Databricks workspace (open this to import the notebooks).')
output databricksWorkspaceUrl string = databricks.outputs.workspaceUrl
@description('Name of the Key Vault (backs the Databricks secret scope).')
output keyVaultName string = keyVault.outputs.keyVaultName
@description('URI of the Key Vault (needed when creating the secret scope).')
output keyVaultUri string = keyVault.outputs.vaultUri

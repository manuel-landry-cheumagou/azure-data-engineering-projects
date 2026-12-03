// main.bicep — Medallion Lakehouse (Project 02)
// Deploys: ADLS Gen2 storage (landing/bronze/silver/gold/checkpoints),
// Azure Databricks workspace (Standard), Key Vault holding the storage
// account key as a secret.
// The Databricks notebooks read the storage key from Key Vault through a
// Key Vault-backed secret scope (created in the workspace, see README
// Step 2). No secrets are stored in this repo and no password is needed
// for this project: the only secret is the storage account key, which
// Bicep reads from the storage account and writes straight into the vault.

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

var namePrefix = 'lakehouse-${environment}'

// Storage account name: 3-24 chars, lowercase letters and numbers only,
// globally unique. uniqueString() keeps it stable per resource group.
var storageAccountName = 'st${uniqueString(resourceGroup().id)}'
var keyVaultName = 'kv-${uniqueString(resourceGroup().id)}'
var databricksWorkspaceName = 'dbw-${namePrefix}'

module storage './modules/storage.bicep' = {
  name: 'storage'
  params: {
    location: location
    storageAccountName: storageAccountName
  }
}

module keyVault './modules/keyvault.bicep' = {
  name: 'keyvault'
  params: {
    location: location
    keyVaultName: keyVaultName
    // The key is read from the storage account at deploy time and stored
    // as a Key Vault secret. It is never written to a file, and it is
    // passed as a parameter (not a module output) so it never appears in
    // deployment outputs.
    storageAccountKey: storageAccount.listKeys().keys[0].value
  }
}

// Existing reference to the storage account created by the storage module,
// used only to read its key for the Key Vault secret above.
resource storageAccount 'Microsoft.Storage/storageAccounts@2023-01-01' existing = {
  name: storageAccountName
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
@description('Name of the Databricks workspace.')
output databricksWorkspaceName string = databricks.outputs.workspaceName
@description('URL of the Databricks workspace (open this to import the notebooks).')
output databricksWorkspaceUrl string = databricks.outputs.workspaceUrl
@description('Name of the Key Vault (backs the Databricks secret scope).')
output keyVaultName string = keyVault.outputs.keyVaultName
@description('URI of the Key Vault (needed when creating the secret scope).')
output keyVaultUri string = keyVault.outputs.vaultUri

// main.bicep — Synapse warehouse (Project 05)
// Deploys: ADLS Gen2 storage (landing/bronze/silver/gold/synapse),
// a Synapse workspace with a dedicated SQL pool (DW100c), and a Key
// Vault holding the storage account key and the SQL admin password.
// The SQL admin password is passed at deploy time only — it is NOT in
// this repo and NOT in main.parameters.json:
//
//   az deployment group create --resource-group rg-synapse-dev \
//     --template-file infra/main.bicep \
//     --parameters infra/main.parameters.json \
//     --parameters sqlAdminPassword='<your strong password>'
//
// The workspace authenticates to the lake with its managed identity,
// so no key ever appears in SQL either.

@description('Short environment name, e.g. dev, test, prod. Used in resource names.')
@minLength(2)
@maxLength(8)
param environment string = 'dev'

@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('SQL admin login name for the Synapse workspace.')
param sqlAdminLogin string = 'sqladmin'

@secure()
@description('SQL admin password. No default — pass it on the command line at deploy time.')
param sqlAdminPassword string

@description('Dedicated SQL pool SKU. DW100c is the smallest (and cheapest).')
@allowed([
  'DW100c'
  'DW200c'
  'DW300c'
  'DW400c'
  'DW500c'
  'DW1000c'
])
param sqlPoolSku string = 'DW100c'

var namePrefix = 'synapse-${environment}'

// Storage account and Key Vault names: 3-24 chars, lowercase letters and
// numbers only, globally unique. uniqueString() keeps them stable per
// resource group.
var storageAccountName = 'st${uniqueString(resourceGroup().id)}'
var keyVaultName = 'kv-${uniqueString(resourceGroup().id)}'
var synapseWorkspaceName = 'syn-${namePrefix}'

module storage './modules/storage.bicep' = {
  name: 'storage'
  params: {
    location: location
    storageAccountName: storageAccountName
  }
}

module synapse './modules/synapse.bicep' = {
  name: 'synapse'
  // No explicit dependsOn needed here: passing
  // storage.outputs.dfsEndpoint as a parameter already orders the
  // workspace after the storage account.
  params: {
    location: location
    workspaceName: synapseWorkspaceName
    sqlAdminLogin: sqlAdminLogin
    sqlAdminPassword: sqlAdminPassword
    defaultDataLakeStorageAccountUrl: storage.outputs.dfsEndpoint
    defaultDataLakeStorageFilesystem: 'synapse'
    sqlPoolName: 'retaildw'
    sqlPoolSku: sqlPoolSku
  }
}

// Existing reference to the storage account, used only to read its key
// for the Key Vault secret. The key is passed as a parameter (not a
// module output) so it never appears in deployment outputs.
resource storageAccount 'Microsoft.Storage/storageAccounts@2023-01-01' existing = {
  name: storageAccountName
}

module keyVault './modules/keyvault.bicep' = {
  name: 'keyvault'
  // The storage key can only be read after the storage account exists —
  // the explicit dependsOn makes that ordering hold (listKeys on an
  // existing resource creates no dependency by itself).
  dependsOn: [
    storage
  ]
  params: {
    location: location
    keyVaultName: keyVaultName
    storageAccountKey: storageAccount.listKeys().keys[0].value
    sqlAdminPassword: sqlAdminPassword
  }
}

@description('Name of the ADLS Gen2 storage account.')
output storageAccountName string = storage.outputs.storageAccountName
@description('DFS endpoint of the storage account (the abfss:// base for external tables).')
output dfsEndpoint string = storage.outputs.dfsEndpoint
@description('Resource ID of the storage account (needed for the role-assignment scope).')
output storageAccountId string = storage.outputs.storageAccountId
@description('Name of the Synapse workspace.')
output synapseWorkspaceName string = synapse.outputs.workspaceName
@description('Synapse Studio URL for the workspace.')
output synapseWorkspaceUrl string = synapse.outputs.workspaceUrl
@description('Principal ID of the workspace managed identity (grant it Storage Blob Data Reader).')
output synapseWorkspacePrincipalId string = synapse.outputs.workspacePrincipalId
@description('Name of the dedicated SQL pool.')
output sqlPoolName string = synapse.outputs.sqlPoolName
@description('Name of the Key Vault.')
output keyVaultName string = keyVault.outputs.keyVaultName

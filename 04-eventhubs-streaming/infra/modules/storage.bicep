// modules/storage.bicep — ADLS Gen2 storage account with streaming zones.
// Hierarchical namespace is what makes a storage account a "data lake"
// (ADLS Gen2) instead of plain blob storage.
//
// Zones:
//   landing     — static reference CSVs (products, customers) for the dims.
//   bronze      — Delta tables, streaming data as received + audit columns.
//   silver      — Delta tables, cleaned and deduplicated (streaming).
//   gold        — Delta tables, streaming aggregates.
//   checkpoints — streaming state: one folder per query. Never delete a
//                 checkpoint while its query is meant to resume —
//                 deleting it makes the query replay from the start.

@description('Azure region.')
param location string

@description('Storage account name. 3-24 chars, lowercase letters/numbers, globally unique.')
param storageAccountName string

resource storage 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    // Hierarchical namespace ON = ADLS Gen2.
    isHnsEnabled: true
    // The lake needs no public blob access; Databricks reaches it with
    // the account key stored in Key Vault.
    allowBlobPublicAccess: false
    minimumTlsVersion: 'TLS1_2'
  }
}

resource blobServices 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: storage
  name: 'default'
}

// One container per zone. The container name IS the zone: notebooks
// address data as abfss://bronze@<account>.dfs.core.windows.net/...
resource landingContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'landing'
  properties: {
    publicAccess: 'None'
  }
}

resource bronzeContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'bronze'
  properties: {
    publicAccess: 'None'
  }
}

resource silverContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'silver'
  properties: {
    publicAccess: 'None'
  }
}

resource goldContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'gold'
  properties: {
    publicAccess: 'None'
  }
}

resource checkpointsContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'checkpoints'
  properties: {
    publicAccess: 'None'
  }
}

@description('Resource ID of the storage account.')
output storageAccountId string = storage.id
@description('Name of the storage account.')
output storageAccountName string = storage.name
@description('DFS endpoint (the ADLS Gen2 endpoint notebooks connect to).')
output dfsEndpoint string = storage.properties.primaryEndpoints.dfs

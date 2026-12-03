// modules/storage.bicep — ADLS Gen2 storage account for the warehouse.
// Hierarchical namespace is what makes a storage account a "data lake"
// (ADLS Gen2) instead of plain blob storage.
//
// Zones:
//   landing  — synthetic CSVs from the data generator (COPY INTO source).
//   bronze   — Delta tables from Project 02, raw data as received.
//   silver   — Delta tables from Project 02, cleaned and deduplicated.
//   gold     — Delta tables from Project 02, reporting aggregates.
//   synapse  — the Synapse workspace's default filesystem (required by
//              the workspace; Synapse writes Spark logs and libraries
//              here).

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
    // The lake needs no public blob access; Synapse reaches it with its
    // managed identity (granted Storage Blob Data Reader, see README).
    allowBlobPublicAccess: false
    minimumTlsVersion: 'TLS1_2'
  }
}

resource blobServices 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: storage
  name: 'default'
}

// One container per zone. The container name IS the zone: external
// tables address data as abfss://bronze@<account>.dfs.core.windows.net/...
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

resource synapseContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'synapse'
  properties: {
    publicAccess: 'None'
  }
}

@description('Resource ID of the storage account.')
output storageAccountId string = storage.id
@description('Name of the storage account.')
output storageAccountName string = storage.name
@description('DFS endpoint (the ADLS Gen2 endpoint Synapse connects to).')
output dfsEndpoint string = storage.properties.primaryEndpoints.dfs

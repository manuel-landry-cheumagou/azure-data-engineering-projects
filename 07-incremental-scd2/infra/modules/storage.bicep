// modules/storage.bicep — ADLS Gen2 storage account with lake zones.
// Hierarchical namespace is what makes a storage account a "data lake"
// (ADLS Gen2) instead of plain blob storage.
// Containers:
//   landing     — source snapshots as received (one dated folder per batch)
//   bronze      — typed Parquet files produced by the ADF Copy activities
//   simulation  — the next source snapshot, staged here so the
//                 pl_simulate_source_changes pipeline can "deliver" it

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
    // The lake needs no public blob access; ADF reaches it via managed identity.
    allowBlobPublicAccess: false
    minimumTlsVersion: 'TLS1_2'
  }
}

resource blobServices 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: storage
  name: 'default'
}

// Raw files as received from the source.
resource landingContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'landing'
  properties: {
    publicAccess: 'None'
  }
}

// Typed Parquet files produced by the ADF Copy activities (bronze zone).
resource bronzeContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'bronze'
  properties: {
    publicAccess: 'None'
  }
}

// Staging area for the next source snapshot (used by the simulation pipeline).
resource simulationContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobServices
  name: 'simulation'
  properties: {
    publicAccess: 'None'
  }
}

@description('Resource ID of the storage account (used for role assignments).')
output storageAccountId string = storage.id
@description('Name of the storage account.')
output storageAccountName string = storage.name
@description('DFS endpoint (the ADLS Gen2 endpoint ADF connects to).')
output dfsEndpoint string = storage.properties.primaryEndpoints.dfs

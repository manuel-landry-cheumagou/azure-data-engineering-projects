// modules/synapse.bicep — Synapse workspace + dedicated SQL pool.
// The workspace gets a system-assigned managed identity: external
// tables and COPY INTO authenticate to the lake as that identity, so
// no storage key ever appears in SQL. Grant it "Storage Blob Data
// Reader" on the storage account (see the README, Step 2).
//
// The dedicated SQL pool is the warehouse. DW100c is the smallest SKU
// — and the only one this portfolio needs. A dedicated pool bills
// compute by the hour WHILE IT RUNS: pause it when you are done
// (README Step 7) or it costs roughly $1.20/hour, 24 hours a day.

@description('Azure region.')
param location string

@description('Synapse workspace name.')
param workspaceName string

@description('SQL admin login name for the workspace.')
param sqlAdminLogin string

@secure()
@description('SQL admin password. Passed at deploy time; also stored in Key Vault as a secret.')
param sqlAdminPassword string

@description('Default Data Lake Storage account URL, e.g. https://<account>.dfs.core.windows.net')
param defaultDataLakeStorageAccountUrl string

@description('Default filesystem (container) for the workspace.')
param defaultDataLakeStorageFilesystem string = 'synapse'

@description('Dedicated SQL pool name.')
param sqlPoolName string = 'retaildw'

@description('Dedicated SQL pool SKU. DW100c is the smallest (and cheapest) — the only one this project needs.')
@allowed([
  'DW100c'
  'DW200c'
  'DW300c'
  'DW400c'
  'DW500c'
  'DW1000c'
])
param sqlPoolSku string = 'DW100c'

resource workspace 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: workspaceName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    defaultDataLakeStorage: {
      accountUrl: defaultDataLakeStorageAccountUrl
      filesystem: defaultDataLakeStorageFilesystem
    }
    sqlAdministratorLogin: sqlAdminLogin
    sqlAdministratorLoginPassword: sqlAdminPassword
    managedVirtualNetwork: 'default'
    publicNetworkAccess: 'Enabled'
    managedResourceGroupName: 'rg-${workspaceName}-managed'
  }
}

resource sqlPool 'Microsoft.Synapse/workspaces/sqlPools@2021-06-01' = {
  parent: workspace
  name: sqlPoolName
  location: location
  sku: {
    name: sqlPoolSku
    tier: 'DataWarehouse'
  }
  properties: {
    collation: 'SQL_Latin1_General_CP1_CI_AS'
    createMode: 'Default'
  }
}

@description('Name of the Synapse workspace.')
output workspaceName string = workspace.name
@description('Synapse Studio URL for the workspace.')
output workspaceUrl string = workspace.properties.connectivityEndpoints.web
@description('Principal ID of the workspace managed identity (grant it Storage Blob Data Reader).')
output workspacePrincipalId string = workspace.identity.principalId
@description('Name of the dedicated SQL pool.')
output sqlPoolName string = sqlPool.name

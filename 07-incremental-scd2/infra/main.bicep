// main.bicep — Incremental Loads & SCD Type 2 Framework (Project 07)
// Deploys: ADLS Gen2 storage, Key Vault, Azure SQL (Basic), Data Factory.
// The Data Factory's system-assigned managed identity is granted:
//   - Storage Blob Data Contributor on the storage account
//   - Key Vault Secrets User on the vault
// No secrets are stored in this repo. The SQL admin password is a secure
// parameter, passed at deploy time:
//   az deployment group create ... --parameters sqlAdminPassword='<password>'

@description('Short environment name, e.g. dev, test, prod. Used in resource names.')
@minLength(2)
@maxLength(8)
param environment string = 'dev'

@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('SQL admin login name.')
param sqlAdminLogin string = 'sqladmin'

@secure()
@description('SQL admin password. Pass at deploy time; never commit it.')
param sqlAdminPassword string

@description('Name of the Azure SQL database.')
param sqlDatabaseName string = 'incrementaldw'

var namePrefix = 'incremental-${environment}'

// Storage account name: 3-24 chars, lowercase letters and numbers only,
// globally unique. uniqueString() keeps it stable per resource group.
var storageAccountName = 'st${uniqueString(resourceGroup().id)}'
// SQL server name: globally unique, lowercase.
var sqlServerName = 'sql-${uniqueString(resourceGroup().id)}'
var keyVaultName = 'kv-${uniqueString(resourceGroup().id)}'
var dataFactoryName = 'adf-${namePrefix}'

module storage './modules/storage.bicep' = {
  name: 'storage'
  params: {
    location: location
    storageAccountName: storageAccountName
  }
}

module sql './modules/sql.bicep' = {
  name: 'sql'
  params: {
    location: location
    sqlServerName: sqlServerName
    sqlDatabaseName: sqlDatabaseName
    sqlAdminLogin: sqlAdminLogin
    sqlAdminPassword: sqlAdminPassword
  }
}

module keyVault './modules/keyvault.bicep' = {
  name: 'keyvault'
  params: {
    location: location
    keyVaultName: keyVaultName
    // The connection string is built from the SQL outputs + the password.
    // It is stored as a Key Vault secret, never in a file.
    sqlConnectionString: 'Server=tcp:${sql.outputs.sqlServerFqdn},1433;Initial Catalog=${sqlDatabaseName};Persist Security Info=False;User ID=${sqlAdminLogin};Password=<redacted>{sqlAdminPassword};MultipleActiveResultSets=False;Encrypt=True;TrustServerCertificate=False;Connection Timeout=30;'
  }
}

module dataFactory './modules/datafactory.bicep' = {
  name: 'datafactory'
  params: {
    location: location
    dataFactoryName: dataFactoryName
  }
}

// --- Role assignments for the Data Factory managed identity ---
// The `existing` references let the assignments scope to the resources
// created by the modules above; dependsOn guarantees ordering.
// (Module outputs cannot be used in a role-assignment name, so the GUID
// is built from the resource names, which are known at deploy start.)

// Storage Blob Data Contributor (lets ADF read landing/ and write bronze/).
resource storageAccount 'Microsoft.Storage/storageAccounts@2023-01-01' existing = {
  name: storageAccountName
}

resource storageRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(resourceGroup().id, storageAccountName, dataFactoryName, 'blob-data-contributor')
  scope: storageAccount
  properties: {
    // Built-in role: Storage Blob Data Contributor
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
  }
  dependsOn: [
    storage
  ]
}

// Key Vault Secrets User (lets ADF read the SQL connection string).
resource vault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

resource kvRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(resourceGroup().id, keyVaultName, dataFactoryName, 'kv-secrets-user')
  scope: vault
  properties: {
    // Built-in role: Key Vault Secrets User
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '4633458b-17de-408a-b874-0445c86b69e6')
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
  }
  dependsOn: [
    keyVault
  ]
}

@description('Name of the ADLS Gen2 storage account.')
output storageAccountName string = storage.outputs.storageAccountName
@description('Name of the Data Factory.')
output dataFactoryName string = dataFactory.outputs.dataFactoryName
@description('Name of the SQL logical server.')
output sqlServerName string = sql.outputs.sqlServerName
@description('SQL server fully-qualified domain name.')
output sqlServerFqdn string = sql.outputs.sqlServerFqdn
@description('Name of the SQL database.')
output sqlDatabaseName string = sqlDatabaseName
@description('Name of the Key Vault.')
output keyVaultName string = keyVault.outputs.keyVaultName

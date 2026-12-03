// modules/keyvault.bicep — Key Vault holding the ADLS Gen2 account key
// and the Synapse SQL admin password.
// The password is passed in as a secure parameter at deploy time and
// never appears in a file. The storage key is read from the storage
// account at deploy time and written straight into the vault — same
// pattern as Projects 02 and 04.

@description('Azure region.')
param location string

@description('Key Vault name. Globally unique.')
param keyVaultName string

@secure()
@description('Primary key of the ADLS Gen2 storage account. Passed by main.bicep; never committed.')
param storageAccountKey string

@secure()
@description('Synapse SQL admin password. Passed by main.bicep; never committed.')
param sqlAdminPassword string

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    // RBAC authorization: access is granted with role assignments,
    // not legacy access policies.
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

resource storageKeySecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'adls-account-key'
  properties: {
    value: storageAccountKey
  }
}

resource sqlPasswordSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'sql-admin-password'
  properties: {
    value: sqlAdminPassword
  }
}

@description('Resource ID of the Key Vault.')
output keyVaultId string = vault.id
@description('Name of the Key Vault.')
output keyVaultName string = vault.name
@description('URI of the vault.')
output vaultUri string = vault.properties.vaultUri

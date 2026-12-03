// modules/keyvault.bicep — Key Vault holding the SQL connection string.
// The pipeline never sees the password: the ADF SQL linked service reads
// the connection string from this secret at runtime.

@description('Azure region.')
param location string

@description('Key Vault name. Globally unique.')
param keyVaultName string

@secure()
@description('Full ADO.NET connection string for the Azure SQL database.')
param sqlConnectionString string

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    // RBAC authorization: access is granted with role assignments
    // (Key Vault Secrets User for the Data Factory identity), not
    // legacy access policies.
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

resource sqlSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'sql-connection-string'
  properties: {
    value: sqlConnectionString
  }
}

@description('Resource ID of the Key Vault (used for role assignments).')
output keyVaultId string = vault.id
@description('Name of the Key Vault.')
output keyVaultName string = vault.name
@description('URI of the vault (used by the ADF Key Vault linked service).')
output vaultUri string = vault.properties.vaultUri

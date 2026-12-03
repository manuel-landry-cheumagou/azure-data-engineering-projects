// modules/keyvault.bicep — Key Vault holding the ADLS Gen2 account key.
// The notebooks never see the key directly: they read it through a
// Key Vault-backed Databricks secret scope named "lakehouse-kv" (created
// in the workspace, see the README, Step 2), which points at this vault.

@description('Azure region.')
param location string

@description('Key Vault name. Globally unique.')
param keyVaultName string

@secure()
@description('Primary key of the ADLS Gen2 storage account. Passed by main.bicep; never committed.')
param storageAccountKey string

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

// The notebooks look this secret up as:
//   dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")
resource storageKeySecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'adls-account-key'
  properties: {
    value: storageAccountKey
  }
}

@description('Resource ID of the Key Vault.')
output keyVaultId string = vault.id
@description('Name of the Key Vault.')
output keyVaultName string = vault.name
@description('URI of the vault (needed when creating the Databricks secret scope).')
output vaultUri string = vault.properties.vaultUri

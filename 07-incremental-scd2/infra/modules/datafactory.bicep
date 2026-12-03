// modules/datafactory.bicep — Azure Data Factory with a system-assigned
// managed identity. The identity is what authenticates to ADLS Gen2 and
// Key Vault; role assignments granting it access live in main.bicep.

@description('Azure region.')
param location string

@description('Data Factory name.')
param dataFactoryName string

resource factory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
}

@description('Name of the Data Factory.')
output dataFactoryName string = factory.name
@description('Principal (object) ID of the factory managed identity.')
output principalId string = factory.identity.principalId

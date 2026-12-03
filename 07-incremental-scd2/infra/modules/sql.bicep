// modules/sql.bicep — Azure SQL logical server + database.
// Basic tier (5 DTU, ~$5/month) is deliberately small: this is a learning
// project with a few thousand rows. Move to Standard S0 or serverless for
// larger data.

@description('Azure region.')
param location string

@description('SQL logical server name. Globally unique, lowercase.')
param sqlServerName string

@description('Database name.')
param sqlDatabaseName string = 'incrementaldw'

@description('SQL admin login name.')
param sqlAdminLogin string = 'sqladmin'

@secure()
@description('SQL admin password. Passed at deploy time; never committed.')
param sqlAdminPassword string

resource server 'Microsoft.Sql/servers@2023-08-01' = {
  name: sqlServerName
  location: location
  properties: {
    administratorLogin: sqlAdminLogin
    administratorLoginPassword: sqlAdminPassword
    minimalTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
  }
}

// Allow other Azure services (including Data Factory) to reach the server.
// Your own workstation still needs its IP added (portal: SQL server ->
// Networking -> Add your client IP) or a private endpoint.
resource allowAzureServices 'Microsoft.Sql/servers/firewallRules@2023-08-01' = {
  parent: server
  name: 'AllowAllWindowsAzureIps'
  properties: {
    startIpAddress: '0.0.0.0'
    endIpAddress: '0.0.0.0'
  }
}

resource database 'Microsoft.Sql/servers/databases@2023-08-01' = {
  parent: server
  name: sqlDatabaseName
  location: location
  sku: {
    // Basic: 5 DTU, 2 GB max. Cheapest workable tier for this project.
    name: 'Basic'
    tier: 'Basic'
  }
  properties: {
    collation: 'SQL_Latin1_General_CP1_CI_AS'
  }
}

@description('Name of the SQL logical server.')
output sqlServerName string = server.name
@description('Fully-qualified domain name of the SQL server.')
output sqlServerFqdn string = server.properties.fullyQualifiedDomainName
@description('Name of the database.')
output sqlDatabaseName string = database.name

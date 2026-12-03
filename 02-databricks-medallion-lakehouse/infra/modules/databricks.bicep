// modules/databricks.bicep — Azure Databricks workspace (Premium tier).
// The workspace is the compute home of the lakehouse: notebooks run on a
// single-node cluster you create inside it (see the README, Step 3).
// Bicep creates the workspace only — clusters and jobs are created in the
// Databricks UI or with the Databricks CLI, because they are workspace
// objects, not ARM resources.
//
// Premium tier is required for new workspaces — Microsoft retired the
// Standard tier on October 1, 2026. Premium is also required for
// Unity Catalog, which this project does not use (tables are registered
// in the workspace Hive metastore with paths in ADLS Gen2).

@description('Azure region.')
param location string

@description('Databricks workspace name.')
param workspaceName string

@description('Databricks pricing tier.')
@allowed([
  'standard'
  'premium'
])
param skuName string = 'premium'

resource workspace 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: workspaceName
  location: location
  sku: {
    name: skuName
  }
  properties: {
    // The managed resource group holds the networking and storage the
    // workspace manages for you. Azure creates it; the name must be
    // unique, so it is derived from the workspace name.
    managedResourceGroupId: subscriptionResourceId(
      'Microsoft.Resources/resourceGroups',
      'rg-${workspaceName}-managed'
    )
  }
}

@description('Name of the Databricks workspace.')
output workspaceName string = workspace.name
@description('URL of the Databricks workspace (open this to import the notebooks).')
output workspaceUrl string = workspace.properties.workspaceUrl

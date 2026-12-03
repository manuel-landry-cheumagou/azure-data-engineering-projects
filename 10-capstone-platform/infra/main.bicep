// main.bicep — Capstone platform additions (Project 10)
//
// This deploys ONLY what the capstone adds on top of Projects 01, 02
// and 05. It does NOT redeploy the factory, the Databricks workspace,
// the Synapse workspace, or the storage account — those come from the
// earlier projects and are referenced here as existing resources.
//
// What it adds:
//   1. A Log Analytics workspace (the platform's log home).
//   2. Diagnostic settings on the EXISTING Data Factory, sending
//      pipeline / activity / trigger run logs into that workspace.
//   3. An action group (email) + a scheduled query alert rule that
//      fires when any capstone activity fails.
//
// Parameters the reader must set (see main.parameters.json):
//   environment, location, dataFactoryName (the factory from Project 01),
//   alertEmail — passed on the CLI only, never committed in the
//   parameters file (same pattern as the SQL admin password in Project 05).

targetScope = 'resourceGroup'

@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('Short environment name, used in resource names.')
@minLength(2)
@maxLength(8)
param environment string

@description('Name of the EXISTING Data Factory from Project 01.')
param dataFactoryName string

@description('Email address the failure alert goes to. Passed on the CLI only.')
param alertEmail string

var namePrefix = 'capstone-${environment}'
var logAnalyticsName = 'log-${namePrefix}'

// The Data Factory already exists (Project 01). Reference it so the
// diagnostic settings can attach to it.
resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' existing = {
  name: dataFactoryName
}

// 1. Log Analytics workspace — the platform's log home. All ADF run
// logs land here, and the KQL queries in monitoring/ read from here.
resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: logAnalyticsName
  location: location
  properties: {
    sku: {
      name: 'PerGB2018'
    }
    retentionInDays: 30
    features: {
      enableLogAccessUsingOnlyResourcePermissions: true
    }
  }
}

// 2. Diagnostic settings on the factory: pipeline runs, activity runs
// and trigger runs, all sent to the Log Analytics workspace above.
// No storage archive — 30 days in Log Analytics is enough for this demo.
resource factoryDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'capstone-diagnostics'
  scope: dataFactory
  properties: {
    workspaceId: logAnalytics.id
    logs: [
      {
        category: 'PipelineRuns'
        enabled: true
      }
      {
        category: 'ActivityRuns'
        enabled: true
      }
      {
        category: 'TriggerRuns'
        enabled: true
      }
    ]
    metrics: [
      {
        category: 'AllMetrics'
        enabled: true
      }
    ]
  }
}

// 3a. Action group — one email receiver. The email address comes from
// the alertEmail parameter, passed on the CLI at deploy time.
resource actionGroup 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: 'ag-${namePrefix}'
  location: 'global'
  properties: {
    groupShortName: 'capstone'
    enabled: true
    emailReceivers: [
      {
        name: 'capstone-owner'
        emailAddress: alertEmail
        useCommonAlertSchema: true
      }
    ]
  }
}

// 3b. Scheduled query alert — fires when any capstone activity failed
// in the last hour. The query reads ADFActivityRun in the workspace
// above, so the alert only works after diagnostic settings are live
// (deploy order in the README matters: workspace + diagnostics first,
// then wait for the first log rows before expecting alerts).
resource failureAlert 'Microsoft.Insights/scheduledQueryRules@2022-06-15' = {
  name: 'alert-${namePrefix}-capstone-failed'
  location: location
  properties: {
    description: 'Capstone activity failed in the last hour. Check ADF Monitor and orchestration/runbook.md.'
    displayName: 'Capstone activity failed'
    enabled: true
    scopes: [
      logAnalytics.id
    ]
    evaluationFrequency: 'PT1H'
    windowSize: 'PT1H'
    criteria: {
      allOf: [
        {
          query: 'ADFActivityRun | where PipelineName == "pl_capstone_daily" | where Status == "Failed" | where TimeGenerated > ago(1h)'
          timeAggregation: 'Count'
          operator: 'GreaterThan'
          threshold: 0
          failingPeriods: {
            numberOfEvaluationPeriods: 1
            minFailingPeriodsToAlert: 1
          }
        }
      ]
    }
    actions: {
      actionGroups: [
        actionGroup.id
      ]
    }
    severity: 2
  }
}

output logAnalyticsWorkspaceId string = logAnalytics.id
output logAnalyticsWorkspaceName string = logAnalytics.name

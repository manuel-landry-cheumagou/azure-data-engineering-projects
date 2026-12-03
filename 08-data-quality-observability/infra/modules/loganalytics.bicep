// modules/loganalytics.bicep — Log Analytics workspace, Data Factory
// diagnostic setting, action group, and the two alert rules.
// The workspace is where the observability half of this project lives:
// ADF pipeline/activity logs land here, the KQL queries in kql/ read
// them, and the dashboard workbook visualises them.
//
// The action group sends email. The address comes from the `alertEmail`
// parameter — pass your own address at deploy time. The default value
// is a placeholder on the reserved example.com domain (it never
// delivers); replace it, or the alerts fire into the void.

@description('Azure region.')
param location string

@description('Log Analytics workspace name.')
param workspaceName string

@description('Data Factory name (for the diagnostic setting).')
param dataFactoryName string

@description('Email address the alerts go to. Replace the placeholder before deploying.')
param alertEmail string = 'change-me@example.com'

@description('Action group name.')
param actionGroupName string = 'dq-alerts'

resource workspace 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: workspaceName
  location: location
  properties: {
    sku: {
      // Pay-as-you-go: ~$2.30/GB ingested. This project ingests
      // kilobytes a day, so the workspace costs well under $1/month.
      name: 'PerGB2018'
    }
    // 30 days is the free retention window; older data is dropped.
    retentionInDays: 30
  }
}

// --- Diagnostic setting: send Data Factory logs to Log Analytics ---
// Without this, ADFPipelineRun and ADFActivityRun are empty and the
// KQL queries and the pipeline-failure alert have nothing to read.
resource factory 'Microsoft.DataFactory/factories@2018-06-01' existing = {
  name: dataFactoryName
}

resource adfDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'send-to-log-analytics'
  scope: factory
  properties: {
    workspaceId: workspace.id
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
  }
}

// --- Action group: who gets woken up ---
resource actionGroup 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: actionGroupName
  location: 'global'
  properties: {
    groupShortName: 'dq-alerts'
    enabled: true
    emailReceivers: [
      {
        name: 'data-engineer'
        emailAddress: alertEmail
        useCommonAlertSchema: true
      }
    ]
  }
}

// --- Alert 1: any Data Factory pipeline run fails ---
// Metric alert on the factory itself: PipelineFailedRuns > 0 in a
// 5-minute window. Fires when the load fails OR when the quality
// checks fail (a failed check activity fails the run by design).
resource pipelineFailureAlert 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: 'dq-pipeline-failure'
  location: 'global'
  properties: {
    description: 'A Data Factory pipeline run failed (load or quality checks).'
    severity: 2
    enabled: true
    scopes: [
      factory.id
    ]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT5M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          criterionType: 'StaticThresholdCriterion'
          name: 'PipelineFailedRuns'
          metricName: 'PipelineFailedRuns'
          operator: 'GreaterThan'
          threshold: 0
          timeAggregation: 'Total'
        }
      ]
    }
    actions: [
      {
        actionGroupId: actionGroup.id
      }
    ]
  }
}

// --- Alert 2: a data quality check failed ---
// Scheduled KQL query over the custom log the check runner forwards
// (DQCheckResults_CL). Fires when any FAIL result appears in the last
// hour. Evaluated every 15 minutes; needs at least one forwarded run
// before it can fire — until then it stays quiet, which is expected.
resource checkFailureAlert 'Microsoft.Insights/scheduledQueryRules@2023-03-15-preview' = {
  name: 'dq-check-failure'
  location: location
  properties: {
    description: 'A data quality check reported FAIL in the last hour.'
    displayName: 'Data quality check failure'
    severity: 2
    enabled: true
    evaluationFrequency: 'PT15M'
    windowSize: 'PT1H'
    scopes: [
      workspace.id
    ]
    targetResourceTypes: [
      'Microsoft.OperationalInsights/workspaces'
    ]
    criteria: {
      allOf: [
        {
          query: 'DQCheckResults_CL | where TimeGenerated > ago(1h) | where Status == "FAIL"'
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
  }
}

@description('Name of the Log Analytics workspace.')
output workspaceName string = workspace.name
@description('Resource ID of the Log Analytics workspace.')
output workspaceId string = workspace.id
@description('Customer (workspace) ID — needed for the check runner --send-to-log-analytics flag.')
output workspaceCustomerId string = workspace.properties.customerId

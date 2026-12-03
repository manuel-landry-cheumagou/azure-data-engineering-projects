// modules/eventhubs.bicep — Event Hubs namespace + event hub + SAS rule.
// The namespace is the entry point of the stream: the producer sends
// order events to the `orders` hub, and notebook 01 reads them with
// Structured Streaming.
//
// Basic tier is the cheapest tier and is all this project needs:
//   - 1 throughput unit = 1 MB/s ingress or 1,000 events/s. The
//     producer sends ~5 events/s, so one unit is far more than enough.
//   - Retention 1–7 days (this project keeps 1 day).
//   - No Kafka endpoint, no Capture, no auto-inflate — none of which
//     this project uses. (Kafka support needs Standard.)
//
// The authorization rule is deliberately least-privilege: Send + Listen
// only, scoped to this one event hub. The notebooks need Listen, the
// producer needs Send; neither needs Manage.

@description('Azure region.')
param location string

@description('Event Hubs namespace name. Globally unique.')
param namespaceName string

@description('Event hub name.')
param eventHubName string = 'orders'

@description('Number of partitions (parallelism). Basic tier allows up to 32.')
@minValue(1)
@maxValue(32)
param partitionCount int = 4

@description('Message retention in days. Basic tier: 1-7.')
@minValue(1)
@maxValue(7)
param retentionInDays int = 1

resource namespace 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: namespaceName
  location: location
  sku: {
    name: 'Basic'
    tier: 'Basic'
    capacity: 1
  }
  properties: {
  }
}

resource eventHub 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: namespace
  name: eventHubName
  properties: {
    partitionCount: partitionCount
    messageRetentionInDays: retentionInDays
  }
}

// Least-privilege rule for the streaming workload, scoped to this hub.
resource streamingRule 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2024-01-01' = {
  parent: eventHub
  name: 'streaming-send-listen'
  properties: {
    rights: [
      'Listen'
      'Send'
    ]
  }
}

@description('Name of the Event Hubs namespace.')
output namespaceName string = namespace.name
@description('Name of the event hub.')
output eventHubName string = eventHub.name

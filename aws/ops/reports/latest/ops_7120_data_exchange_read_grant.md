# 7120 - the engines' role may read what the account is entitled to on AWS Data Exchange (one inline grant)

**Status:** failure  
**Duration:** 0.7s  
**Finished:** 2026-11-30T21:51:44+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed | policy | principals |
|---|---|---|
| 1 | dataexchange-entitled-read | 1 |

## Log
## role lambda-execution-role

- `21:51:44` attached policies: ['justhodl-reconcile-daily-internals', 'justhodl-reconcile-six-brief-schedules', 'justhodl-deny-rogue-compute', 'justhodl-deny-fleet-self-modify', 'AmazonSSMFullAccess', 'AmazonSESFullAccess', 'AWSLambdaBasicExecutionRole', 'AWSLambdaRole', 'AmazonDynamoDBFullAccess', 'AmazonS3FullAccess']
- `21:51:44` inline policies before: ['a2a-wake-backend-agent', 'api-keys-admin-permissions', 'Audit20260909PrivateArtifactIdentity', 'ddb-push-subscriptions', 'ddb-websocket-connections', 'execute-api-manage-connections', 'fleet-monitor-perms', 'HealthMonitorEventBridgeRead', 'HealthMonitorTelegramSSM', 'jh-llm-cost-governance', 'jh-schedule-reconciler', 'justhodl-ai-sagemaker-control', 'justhodl-dlq-send', 'justhodl-fleet-monitor-perm', 'justhodl-owned-inference-invoke', 'justhodl-schedule-selfheal', 'lambda-describe-self-and-peers', 'lambda-publish-events', 'SESPolicy', 'signal-registry-ddb-write', 'smartwake-events', 'ssm-ai-chat-auth-read', 'ssm-justhodl-alerts-read', 'ssm-justhodl-nowcast-state', 'ssm-push-vapid']
- `21:51:44` before: {'dataexchange:ListDataSets': 'implicitDeny', 'dataexchange:GetDataSet': 'implicitDeny', 'dataexchange:ListDataSetRevisions': 'implicitDeny', 'dataexchange:GetRevision': 'implicitDeny', 'dataexchange:ListRevisionAssets': 'implicitDeny', 'dataexchange:GetAsset': 'implicitDeny', 'dataexchange:CreateDataSet': 'implicitDeny', 'dataexchange:DeleteDataSet': 'implicitDeny', 'dataexchange:CreateRevision': 'implicitDeny', 'dataexchange:PublishDataSet': 'implicitDeny', 'dataexchange:SendApiAsset': 'implicitDeny'}
- `21:51:44` ✗ the policy was not put (LimitExceeded): nothing else is tried

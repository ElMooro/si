# 7121 - who may be let read AWS Data Exchange, inside the sealed guardrails (read-only)

**Status:** success  
**Duration:** 1.7s  
**Finished:** 2026-11-30T21:44:31+00:00  

## Data

| engine_read_today | read_only | runner_may_grant_role |
|---|---|---|
| ["implicitDeny"] | True | allowed |

## Log
## 1. What the sealed policies deny

- `21:44:29` justhodl-deny-rogue-compute / DenyRogueCompute: Deny, 84 actions; the IAM, Marketplace and Data Exchange ones: ['aws-marketplace:Subscribe', 'aws-marketplace:AcceptAgreement*', 'iam:CreateUser', 'iam:CreateAccessKey', 'iam:CreateLoginProfile', 'iam:UpdateLoginProfile', 'iam:AttachUserPolicy', 'iam:PutUserPolicy']; on ['*']
- `21:44:29` justhodl-deny-rogue-compute / SealPolicyObject: Deny, 4 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DeletePolicy', 'iam:DeletePolicyVersion', 'iam:CreatePolicyVersion', 'iam:SetDefaultPolicyVersion']; on ['arn:aws:iam::[account]:policy/justhodl-deny-rogue-compute']; with a condition
- `21:44:29` justhodl-deny-rogue-compute / SealAttachment: Deny, 3 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DetachGroupPolicy', 'iam:DetachRolePolicy', 'iam:DetachUserPolicy']; on ['*']; with a condition
- `21:44:29` justhodl-deny-fleet-self-modify / DenyFleetSelfModify: Deny, 26 actions; the IAM, Marketplace and Data Exchange ones: ['iam:CreateRole', 'iam:AttachRolePolicy', 'iam:PutRolePolicy', 'iam:CreatePolicy', 'iam:CreatePolicyVersion', 'iam:PassRole', 'iam:UpdateAssumeRolePolicy']; on ['*']
- `21:44:29` justhodl-deny-fleet-self-modify / SealPolicyObject: Deny, 4 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DeletePolicy', 'iam:DeletePolicyVersion', 'iam:CreatePolicyVersion', 'iam:SetDefaultPolicyVersion']; on ['arn:aws:iam::[account]:policy/justhodl-deny-fleet-self-modify']; with a condition
- `21:44:29` justhodl-deny-fleet-self-modify / SealAttachment: Deny, 3 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DetachGroupPolicy', 'iam:DetachRolePolicy', 'iam:DetachUserPolicy']; on ['*']; with a condition
- `21:44:30` justhodl-deny-runner-escape / DenyRunnerEscape: Deny, 6 actions; the IAM, Marketplace and Data Exchange ones: ['iam:AddUserToGroup', 'iam:RemoveUserFromGroup', 'iam:CreateGroup', 'iam:DeleteGroup', 'iam:UpdateAssumeRolePolicy']; on ['*']
- `21:44:30` justhodl-deny-runner-escape / SealPolicyObject: Deny, 4 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DeletePolicy', 'iam:DeletePolicyVersion', 'iam:CreatePolicyVersion', 'iam:SetDefaultPolicyVersion']; on ['arn:aws:iam::[account]:policy/justhodl-deny-runner-escape']; with a condition
- `21:44:30` justhodl-deny-runner-escape / SealAttachment: Deny, 3 actions; the IAM, Marketplace and Data Exchange ones: ['iam:DetachGroupPolicy', 'iam:DetachRolePolicy', 'iam:DetachUserPolicy']; on ['*']; with a condition
## 2. Simulations (nothing is changed)

- `21:44:30` the runner, on the engines' role lambda-execution-role: {'iam:PutRolePolicy': 'allowed', 'iam:DeleteRolePolicy': 'allowed', 'iam:GetRolePolicy': 'allowed'}
- `21:44:30` the runner, on users and groups (the seal): {'iam:PutUserPolicy': 'explicitDeny', 'iam:AttachUserPolicy': 'explicitDeny', 'iam:PutGroupPolicy': 'allowed', 'iam:AttachGroupPolicy': 'allowed'}
- `21:44:30` the engines' role today, for Data Exchange's read actions: {'dataexchange:ListDataSets': 'implicitDeny', 'dataexchange:GetDataSet': 'implicitDeny', 'dataexchange:ListDataSetRevisions': 'implicitDeny', 'dataexchange:GetRevision': 'implicitDeny', 'dataexchange:ListRevisionAssets': 'implicitDeny', 'dataexchange:GetAsset': 'implicitDeny', 'dataexchange:GetJob': 'implicitDeny', 'dataexchange:StartJob': 'implicitDeny', 'dataexchange:CreateJob': 'implicitDeny'}
- `21:44:31` the engines' role, for subscribing and publishing: {'aws-marketplace:Subscribe': 'explicitDeny', 'dataexchange:CreateDataSet': 'implicitDeny', 'dataexchange:PublishDataSet': 'implicitDeny'}
- `21:44:31` lambda-execution-role: attached ['justhodl-reconcile-daily-internals', 'justhodl-reconcile-six-brief-schedules', 'justhodl-deny-rogue-compute', 'justhodl-deny-fleet-self-modify', 'AmazonSSMFullAccess', 'AmazonSESFullAccess', 'AWSLambdaBasicExecutionRole', 'AWSLambdaRole', 'AmazonDynamoDBFullAccess', 'AmazonS3FullAccess']; inline ['a2a-wake-backend-agent', 'api-keys-admin-permissions', 'Audit20260909PrivateArtifactIdentity', 'ddb-push-subscriptions', 'ddb-websocket-connections', 'execute-api-manage-connections', 'fleet-monitor-perms', 'HealthMonitorEventBridgeRead', 'HealthMonitorTelegramSSM', 'jh-llm-cost-governance', 'jh-schedule-reconciler', 'justhodl-ai-sagemaker-control', 'justhodl-dlq-send', 'justhodl-fleet-monitor-perm', 'justhodl-owned-inference-invoke', 'justhodl-schedule-selfheal', 'lambda-describe-self-and-peers', 'lambda-publish-events', 'SESPolicy', 'signal-registry-ddb-write', 'smartwake-events', 'ssm-ai-chat-auth-read', 'ssm-justhodl-alerts-read', 'ssm-justhodl-nowcast-state', 'ssm-push-vapid']
- `21:44:31` ✅ a narrow inline grant on the engines' role is left open by the guardrails as they stand; Data Exchange's read actions are simply not granted (implicit deny): no seal names them for that role today

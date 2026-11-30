# 7120 - justhodl-etf-global-role: reads Data Exchange, keeps its own corner of the warehouse, sealed like every engine role

**Status:** success  
**Duration:** 4.1s  
**Finished:** 2026-11-30T21:59:13+00:00  

## Data

| failed | role |
|---|---|
| 0 | justhodl-etf-global-role |

## Log
- `21:59:09` ✅ the role is made, trusted by lambda.amazonaws.com only
- `21:59:09` ✅ it is trusted by Lambda and no one else: [{'Service': 'lambda.amazonaws.com'}]
- `21:59:10` ✅ attached, and nothing else: ['AWSLambdaBasicExecutionRole', 'justhodl-deny-fleet-self-modify', 'justhodl-deny-rogue-compute']
- `21:59:10` ✅ inline, and nothing else: ['dataexchange-entitled-read', 'etf-global-warehouse']
- `21:59:10` dataexchange-entitled-read: {"Version": "2012-10-17", "Statement": [{"Sid": "EntitledDataRead", "Effect": "Allow", "Action": ["dataexchange:ListDataSets", "dataexchange:GetDataSet", "dataexchange:ListDataSetRevisions", "dataexchange:GetRevision", "dataexchange:ListRevisionAssets", "dataexchange:GetAsset", "dataexchange:GetJob", "dataexchange:StartJob", "dataexchange:CancelJob"], "Resource": "*"}, {"Sid": "ExportJobsOnly", "Effect": "Allow", "Action": "dataexchange:CreateJob", "Resource": "*", "Condition": {"StringEquals": {"dataexchange:JobType": ["EXPORT_ASSET_TO_SIGNED_URL", "EXPORT_ASSETS_TO_S3", "EXPORT_REVISIONS_TO_S3"]}}}]}
- `21:59:10` etf-global-warehouse: {"Version": "2012-10-17", "Statement": [{"Sid": "ItsOwnCorner", "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": ["arn:aws:s3:::justhodl-dashboard-live/data/warm/etf-global/*", "arn:aws:s3:::justhodl-dashboard-live/etf-global/*"]}, {"Sid": "ListItsOwnCorner", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::justhodl-dashboard-live", "Condition": {"StringLike": {"s3:prefix": ["data/warm/etf-global/*", "etf-global/*"]}}}]}
## Proved by simulation

- `21:59:10` ✅ it may read Data Exchange and run export jobs: all nine read actions allowed
- `21:59:11` ✅ it may not publish, delete, import or subscribe: {'dataexchange:CreateDataSet': 'implicitDeny', 'dataexchange:DeleteDataSet': 'implicitDeny', 'dataexchange:CreateRevision': 'implicitDeny', 'dataexchange:PublishDataSet': 'implicitDeny', 'aws-marketplace:Subscribe': 'explicitDeny'}; an import job implicitDeny
- `21:59:11` ✅ it reads and writes its own corner {'s3:GetObject': 'allowed', 's3:PutObject': 'allowed'}, no other key of the bucket {'s3:GetObject': 'implicitDeny', 's3:PutObject': 'implicitDeny', 's3:DeleteObject': 'implicitDeny'}, and deletes nothing {'s3:DeleteObject': 'implicitDeny'}
- `21:59:12` ✅ the seals hold on it as on every engine role (explicit deny): {'sagemaker:CreateEndpoint': 'explicitDeny', 'ec2:RunInstances': 'explicitDeny', 'bedrock:InvokeModel': 'explicitDeny', 'iam:PutRolePolicy': 'explicitDeny', 'iam:CreateRole': 'explicitDeny', 'iam:PassRole': 'explicitDeny', 'lambda:UpdateFunctionCode': 'explicitDeny', 'sts:AssumeRole': 'explicitDeny', 'iam:CreateAccessKey': 'explicitDeny'}
- `21:59:13` ✅ it can start no engine, read no key, publish no event: {'lambda:InvokeFunction': 'implicitDeny', 'ssm:GetParameter': 'implicitDeny', 'dynamodb:PutItem': 'implicitDeny', 'events:PutEvents': 'implicitDeny', 'sns:Publish': 'implicitDeny', 'sqs:SendMessage': 'implicitDeny'}

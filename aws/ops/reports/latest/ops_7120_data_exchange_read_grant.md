# 7120 - the ops runner may read what the account is entitled to on AWS Data Exchange (one grant)

**Status:** failure  
**Duration:** 1.2s  
**Finished:** 2026-11-30T21:41:39+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7120_data_exchange_read_grant.py", line 122, in main
    fails += not grant(iam, r, kind, name, arn)
                 ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7120_data_exchange_read_grant.py", line 65, in grant
    iam.put_user_policy(UserName=name, PolicyName=POLICY, PolicyDocument=json.dumps(DOC))
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 612, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1100, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.exceptions.ClientError: An error occurred (AccessDenied) when calling the PutUserPolicy operation: User: arn:aws:iam::857687956942:user/github-actions-justhodl is not authorized to perform: iam:PutUserPolicy on resource: user github-actions-justhodl with an explicit deny in an identity-based policy: arn:aws:iam::857687956942:policy/justhodl-deny-rogue-compute. Go to https://us-east-1.console.aws.amazon.com/iam/home?region=us-east-1#/authorization-details/93rvuptko2wvu1jhazopyz3g9 for complete details, or call the GetRequestAuthorizationDetails API with the following authorization id: 93rvuptko2wvu1jhazopyz3g9

```

## Log
- `21:41:38` the runner asks as a user
## user github-actions-justhodl

- `21:41:39` groups: ['justhodl-runner-ecr', 'jhk-step-functions', 'justhodl-quota-admins', 'jh-automation']
- `21:41:39` attached policies: ['JustHodlWssBootstrap', 'AmazonSSMFullAccess', 'CloudWatchReadOnlyAccess', 'IAMFullAccess', 'CloudWatchLogsFullAccess', 'AmazonSNSFullAccess', 'AmazonSQSFullAccess', 'AmazonS3FullAccess', 'AmazonEventBridgeFullAccess', 'AWSLambda_FullAccess']
- `21:41:39` inline policies before: ['CostExplorerRead', 'DynamoDBContinuousBackups', 'DynamoDBManageTables', 'justhodl-ddb-create-and-manage', 'justhodl-sqs-sns-access', 'outcomes-updateitem']
- `21:41:39` before: {'dataexchange:ListDataSets': 'implicitDeny', 'dataexchange:GetDataSet': 'implicitDeny', 'dataexchange:ListDataSetRevisions': 'implicitDeny', 'dataexchange:GetRevision': 'implicitDeny', 'dataexchange:ListRevisionAssets': 'implicitDeny', 'dataexchange:GetAsset': 'implicitDeny', 'dataexchange:CreateDataSet': 'implicitDeny', 'dataexchange:DeleteDataSet': 'implicitDeny', 'dataexchange:CreateRevision': 'implicitDeny', 'dataexchange:PublishDataSet': 'implicitDeny', 'dataexchange:SendApiAsset': 'implicitDeny'}

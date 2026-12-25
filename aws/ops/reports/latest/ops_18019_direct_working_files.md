- `03:29:18` in the folder: [('_fred_now.json.gz', 13732781, '2026-12-25 00:25'), ('_match_us.json.gz', 29403, '2026-12-25 00:27'), ('_match_us2.json.gz', 35173, '2026-12-25 00:35'), ('_match_us3.json.gz', 7605, '2026-12-25 00:40'), ('_match_us4.json.gz', 1790, '2026-12-25 00:44'), ('_match_us5.json.gz', 1379, '2026-12-25 00:58'), ('_match_world.json.gz', 28488, '2026-12-25 00:32'), ('_survey.json.gz', 148455, '2026-12-24 23:47')]
- `03:29:18` staying: []
**Status:** failure  
**Duration:** 0.4s  
**Finished:** 2026-12-25T03:29:18+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18019_direct_working_files.py", line 26, in main
    s3.delete_object(Bucket=BUCKET, Key=REDACTED"Key"])
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.AccessDenied: An error occurred (AccessDenied) when calling the DeleteObject operation: User: arn:aws:iam::857687956942:user/github-actions-justhodl is not authorized to perform: s3:DeleteObject on resource: "arn:aws:s3:::justhodl-dashboard-live/data/warm/fred-direct/_fred_now.json.gz" with an explicit deny in a resource-based policy

```

## Log


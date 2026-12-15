- `21:58:17` NASDAQ:KRX entry {'kind': 'yahoo', 'symbol': 'KRX.F', 'name': 'KINGSPAN GROUP PLC', 'rule': 'openfigi-proxy', 'why': "same share (OpenFIGI: KINGSPAN GROUP PLC) on its .F listing; NASDAQ's own quote is not free"}
- `21:58:17` NASDAQ:KRZ entry {'kind': 'yahoo', 'symbol': 'KRZ.F', 'name': 'KERRY GROUP PLC-A', 'rule': 'openfigi-proxy', 'why': "same share (OpenFIGI: KERRY GROUP PLC-A) on its .F listing; NASDAQ's own quote is not free"}
**Status:** failure  
**Duration:** 0.8s  
**Finished:** 2026-12-15T21:58:18+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8005_remove_wrong_openfigi_proxies.py", line 53, in main
    s3.delete_object(Bucket=P.BUCKET, Key=k)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 658, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1146, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.AccessDenied: An error occurred (AccessDenied) when calling the DeleteObject operation: User: arn:aws:iam::857687956942:user/github-actions-justhodl is not authorized to perform: s3:DeleteObject on resource: "arn:aws:s3:::justhodl-dashboard-live/data/warm/free-lanes/alias/NASDAQ__KRX.json.gz" with an explicit deny in a resource-based policy

```

## Log
- `21:58:17` NYSE:HUV entry {'kind': 'yahoo', 'symbol': 'HUV.F', 'name': 'HUNG HING PRINT GROUP LTD', 'rule': 'openfigi-proxy', 'why': "same share (OpenFIGI: HUNG HING PRINT GROUP LTD) on its .F listing; NYSE's own quote is not free"}

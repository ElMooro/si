- `15:03:06` run: ['REPORT RequestId: 1950edeb-3a70-48f3-8438-914afc40ed19\tDuration: 59823.70 ms\tBilled Duration: 60564 ms\tMemory Size: 1024 MB\tMax Memory Used: 448 MB\tInit Duration: 740.16 ms\t']
- `15:03:06` ✅ engine ran: {"ok": true, "elapsed_s": 43.6, "newest_auction": "2026-12-23", "newest_buyback": "2026-12-22", "today": "2026-12-23", "headline": "$54.4B non-bills: mixed participation · $80.7B bills", "notes": ["bu
**Status:** failure  
**Duration:** 66.8s  
**Finished:** 2026-12-24T15:03:06+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17302_auction_lab_live.py", line 49, in main
    d, n = read("data/auction-lab.json")
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17302_auction_lab_live.py", line 35, in read
    o = s3.get_object(Bucket=BUCKET, Key=REDACTED
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.

```

## Log
- `15:03:06` ✗ page part: {"error": "ValueError: the record came short: {'n': 4010, 'first': '1979-10-31', 'last': '2026-12-23', 'bidders_since': '2023-10-04', 'cover_published_since': '2023-10-10', 'bills_since': '2023-10-04'}"}

- `23:00:58` ✅ justhodl-crypto-markets 9 s: {"ok": true, "bytes": {"options": 19804, "funds": 18992, "funding": 31257, "ether": 63107, "mood": 16447, "yields": 5409}, "notes": ["pmc not read (HTTP Error 406: Not Acceptable)", "pmb not read (HTTP Error 406: Not Acceptable)"], "seconds": 8}
- `23:01:01` ✅ justhodl-crypto-desk 3 s: {"ok": true, "bytes": [3868, 67845, 32545], "seconds": 3, "notes": [], "silent": [], "missing": []}
**Status:** failure  
**Duration:** 12.5s  
**Finished:** 2026-12-31T23:01:02+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19908_crypto_desk_live_proof.py", line 48, in main
    h = s3.head_object(Bucket="justhodl-dashboard-live", Key="data/%s.json" % k)
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.exceptions.ClientError: An error occurred (404) when calling the HeadObject operation: Not Found

```

## Log
- `23:01:02` crypto-options-desk 19804 bytes 2026-12-31 23:00:59+00:00
- `23:01:02` crypto-funds 18992 bytes 2026-12-31 23:00:59+00:00
- `23:01:02` crypto-funding-map 31257 bytes 2026-12-31 23:00:59+00:00
- `23:01:02` ether-desk 63107 bytes 2026-12-31 23:00:59+00:00
- `23:01:02` crypto-mood 16447 bytes 2026-12-31 23:00:59+00:00
- `23:01:02` crypto-yields 5409 bytes 2026-12-31 23:00:59+00:00

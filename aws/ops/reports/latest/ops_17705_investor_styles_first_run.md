- `20:13:47` ✅ justhodl-investor-styles 1.0.0 is deployed
- `20:13:49` schedule added to the bucket's manifest
**Status:** failure  
**Duration:** 83.5s  
**Finished:** 2026-12-24T20:13:49+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17705_investor_styles_first_run.py", line 64, in main
    g = sch.get_schedule(Name=mine[0]["name"])
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.ResourceNotFoundException: An error occurred (ResourceNotFoundException) when calling the GetSchedule operation: Schedule justhodl-investor-styles-daily does not exist.

```

## Log


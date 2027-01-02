- `01:04:51` ✅ new-orders: cron(20 15 * * ? *) UTC, ENABLED
- `01:04:51` ✅ leading-indicators: cron(26 13 * * ? *) UTC, ENABLED
**Status:** failure  
**Duration:** 21.5s  
**Finished:** 2027-01-02T01:05:12+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_20182_daily_jobs_clock.py", line 66, in main
    log = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-" + j, startTime=int(due.timestamp() * 1000) - 5000, filterPattern='"REPORT RequestId"').get("events", []) if d == was[j] else []
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.ResourceNotFoundException: An error occurred (ResourceNotFoundException) when calling the FilterLogEvents operation: The specified log group does not exist.

```

## Log
- `01:04:51` ✅ boom-signs: cron(45 11 ? * TUE-SAT *) UTC, ENABLED
- `01:04:52` ✅ spx-direction: cron(47 7 * * ? *) UTC, ENABLED
- `01:04:52` the scheduler starts them at 01:06:30 UTC

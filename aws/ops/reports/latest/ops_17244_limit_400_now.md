# ops 17244 - the $400 month

**Status:** failure  
**Duration:** 5.8s  
**Finished:** 2026-12-25T16:53:04+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17244_limit_400_now.py", line 69, in main
    out = json.loads(lam.invoke(FunctionName=GOV, Payload=json.dumps({"action": "tick", "source": "ops"}).encode())["Payload"].read())
                     ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.TooManyRequestsException: An error occurred (TooManyRequestsException) when calling the Invoke operation (reached max retries: 1): Rate Exceeded.

```

## Log
- `16:52:59` ✅ at $400 the month so far is below every line: nothing is paused by the change
- `16:52:59` ✅ the guard's settings: $400, narrower lines, quicker fuses
- `16:53:03` ✅ AWS alert JustHodl-Monthly-Hard-Cap-400: 5 notices
- `16:53:03` ✅ the daily alert: $20

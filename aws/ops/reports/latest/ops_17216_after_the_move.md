# ops 17216 - after the move (read only)

**Status:** failure  
**Duration:** 15.0s  
**Finished:** 2026-12-24T15:20:30+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17216_after_the_move.py", line 57, in main
    res["loads"] = ask('filter @type="REPORT" | fields @duration/1000 as s | stats count() as n, avg(s) as a, pct(s,50) as p50, max(@maxMemoryUsed)/1e6 as mb by s>=8 and s<60 as load', put)
                   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17216_after_the_move.py", line 49, in ask
    q = logs.start_query(logGroupName="/aws/lambda/justhodl-symdir", startTime=int(a.timestamp()), endTime=int(now.timestamp()), queryString=text)["queryId"]
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.MalformedQueryException: An error occurred (MalformedQueryException) when calling the StartQuery operation: unexpected symbol found e6 at line 1 and position 202 (Service: AWSLogs; Status Code: 400; Error Code: MalformedQueryException; Request ID: 6f575760-8b09-490a-ae94-7c27bebca11a; Proxy: null)

```

## Log
- `15:20:30` on the cheaper processor: 97 of 98
- `15:20:30` ran since: 5 engines, 485 runs, 0 errors

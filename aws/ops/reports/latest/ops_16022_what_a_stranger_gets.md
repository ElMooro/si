
**Status:** failure  
**Duration:** 177.8s  
**Finished:** 2026-12-25T16:33:21+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/ran/ops_16022_what_a_stranger_gets.py", line 120, in <module>
    main(rep)
  File "/home/runner/work/si/si/aws/ops/ran/ops_16022_what_a_stranger_gets.py", line 87, in main
    paths = [r["path"] for r in a1.get_resources(restApiId=x["id"], limit=500)["items"] if set(r.get("resourceMethods", {})) & {"GET", "ANY"}][:3] or ["/"]
                                ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.TooManyRequestsException: An error occurred (TooManyRequestsException) when calling the GetResources operation (reached max retries: 2): Too Many Requests

```

## Log


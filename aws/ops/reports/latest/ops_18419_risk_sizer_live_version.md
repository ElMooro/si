# ops 18419 - risk sizer: live version with the current secret

**Status:** failure  
**Duration:** 0.9s  
**Finished:** 2026-12-27T11:16:32+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18419_risk_sizer_live_version.py", line 37, in main
    for t in ev.list_targets_by_rule(Rule="justhodl-risk-sizer-daily").get("Targets", []):
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 659, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.ResourceNotFoundException: An error occurred (ResourceNotFoundException) when calling the ListTargetsByRule operation: Rule justhodl-risk-sizer-daily does not exist on EventBus default.

```

## Log
- `11:16:32` ✅ live moved from version 7 to 8. UNDO: update_alias FunctionVersion=7

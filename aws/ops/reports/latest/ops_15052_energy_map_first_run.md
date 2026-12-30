- `07:07:37` log:     response = self.parent.error(
- `07:07:37` log:   File "/var/lang/lib/python3.12/urllib/request.py", line 559, in error
**Status:** failure  
**Duration:** 20.2s  
**Finished:** 2026-12-30T07:07:37+00:00  

## Error

```
SystemExit: 1
```

## Log
- `07:07:37` log:     return self._call_chain(*args)
- `07:07:37` log:   File "/var/lang/lib/python3.12/urllib/request.py", line 492, in _call_chain
- `07:07:37` log:     result = func(*args)
- `07:07:37` log:   File "/var/lang/lib/python3.12/urllib/request.py", line 639, in http_error_default
- `07:07:37` log:     raise HTTPError(req.full_url, code, msg, hdrs, fp)
- `07:07:37` log: REPORT RequestId: 0c12adca-39c1-4cf2-b1b1-e4897cf0e996	Duration: 19301.86 ms	Billed Duration: 19426 ms	Memory Size: 1536 MB	Max Memory Used: 101 MB	Init Duration: 124.05 ms	
- `07:07:37` run 1 in 20 s: {"errorMessage": "HTTP Error 403: Forbidden", "errorType": "HTTPError", "requestId": "0c12adca-39c1-4cf2-b1b1-e4897cf0e996", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 184, in lambda_handler\n    return run(event, context)\n", "  File \"/var/task/lambda_function.py\", line 117, in run\n    meta = json.loads(fetch(API + \"?\" + urllib.parse.urlencode({\"api_key\": key})))[\"respo
- `07:07:37` ✗ {'errorMessage': 'HTTP Error 403: Forbidden', 'errorType': 'HTTPError', 'requestId': '0c12adca-39c1-4cf2-b1b1-e4897cf0e996', 'stackTrace': ['  File "/var/task/lambda_function.py", line 184, in lambda_handler\n    return run(event, context)\n', '  File "/var/task/lambda_function.py", line 117, in run\n    meta = json.loads(fetch(API + "?" + urllib.parse.urlencode({"api_key": key})))["response"]\n',

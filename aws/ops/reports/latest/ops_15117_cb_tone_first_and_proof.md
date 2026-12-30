- `21:54:27` log:     return run(event, context)
- `21:54:27` log:   File "/var/task/lambda_function.py", line 166, in run
**Status:** failure  
**Duration:** 149.2s  
**Finished:** 2026-12-30T21:54:27+00:00  

## Error

```
SystemExit: 1
```

## Log
- `21:54:27` log:     size = put_json(client, DOC, doc, max_age=1800)
- `21:54:27` log:   File "/var/task/lambda_function.py", line 59, in put_json
- `21:54:27` log:     body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
- `21:54:27` log:   File "/var/lang/lib/python3.12/json/__init__.py", line 238, in dumps
- `21:54:27` log:     **kw).encode(obj)
- `21:54:27` log:   File "/var/lang/lib/python3.12/json/encoder.py", line 200, in encode
- `21:54:27` log:     chunks = self.iterencode(o, _one_shot=True)
- `21:54:27` log:   File "/var/lang/lib/python3.12/json/encoder.py", line 258, in iterencode
- `21:54:27` log:     return _iterencode(o, 0)
- `21:54:27` log: REPORT RequestId: 520d093e-921d-4276-a422-301901782e74	Duration: 148354.43 ms	Billed Duration: 148520 ms	Memory Size: 3008 MB	Max Memory Used: 2512 MB	Init Duration: 165.08 ms	
- `21:54:27` run in 149 s: {"errorMessage": "Out of range float values are not JSON compliant: nan", "errorType": "ValueError", "requestId": "520d093e-921d-4276-a422-301901782e74", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 175, in lambda_handler\n    return run(event, context)\n", "  File \"/var/task/lambda_function.py\", line 166, in run\n    size = put_json(client, DOC, doc, max_age=1800)\n", "  File \"/var/task/lambda_function.py\", line 59, in put_json\n    body = json.dumps(obj, separators=(\",\",
- `21:54:27` ✗ {'errorMessage': 'Out of range float values are not JSON compliant: nan', 'errorType': 'ValueError', 'requestId': '520d093e-921d-4276-a422-301901782e74', 'stackTrace': ['  File "/var/task/lambda_function.py", line 175, in lambda_handler\n    return run(event, context)\n', '  File "/var/task/lambda_function.py", line 166, in run\n    size = put_json(client, DOC, doc, max_age=1800)\n', '  File "/var/task/lambda_function.py", line 59, in put_json\n    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()\n', '  File "/var/lang/lib/python3.12/json/__init__.py", line 238, in dumps

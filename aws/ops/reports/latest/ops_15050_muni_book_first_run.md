- `07:05:13` log:     return run(event, context)
- `07:05:13` log:   File "/var/task/lambda_function.py", line 213, in run
**Status:** failure  
**Duration:** 486.2s  
**Finished:** 2026-12-30T07:05:13+00:00  

## Error

```
SystemExit: 1
```

## Log
- `07:05:13` log:     doc["read"] = B.read_line(doc)
- `07:05:13` log:   File "/var/task/mu_build.py", line 208, in read_line
- `07:05:13` log:     p10 = point(cv, 10)
- `07:05:13` log:   File "/var/task/mu_build.py", line 137, in point
- `07:05:13` log:     for pt, y, n, v in cv:
- `07:05:13` log: REPORT RequestId: 3d008466-fe29-4df7-b5e8-0767e8d4c5a1	Duration: 485180.57 ms	Billed Duration: 485340 ms	Memory Size: 1536 MB	Max Memory Used: 133 MB	Init Duration: 159.18 ms	
- `07:05:13` run 1 in 486 s: {"errorMessage": "too many values to unpack (expected 4)", "errorType": "ValueError", "requestId": "3d008466-fe29-4df7-b5e8-0767e8d4c5a1", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 222, in lambda_handler\n    return run(event, context)\n", "  File \"/var/task/lambda_function.py\", line 213, in run\n    doc[\"read\"] = B.read_line(doc)\n", "  File \"/var/task/mu_build.py\", line
- `07:05:13` ✗ {'errorMessage': 'too many values to unpack (expected 4)', 'errorType': 'ValueError', 'requestId': '3d008466-fe29-4df7-b5e8-0767e8d4c5a1', 'stackTrace': ['  File "/var/task/lambda_function.py", line 222, in lambda_handler\n    return run(event, context)\n', '  File "/var/task/lambda_function.py", line 213, in run\n    doc["read"] = B.read_line(doc)\n', '  File "/var/task/mu_build.py", line 208, in

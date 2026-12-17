## 1. deploy (bridge, the deploy queue is long) and schedule

**Status:** failure  
**Duration:** 13.6s  
**Finished:** 2026-12-17T07:59:10+00:00  

## Error

```
SystemExit: 1
```

## Log
- `07:58:57` ✅ role matches config.json
- `07:58:57` zip 1334745 bytes
- `07:58:57`   Lambda exists — updating
- `07:59:03` ✅   ✓ updated justhodl-risk-reward
- `07:59:09` ✅ justhodl-risk-reward Active, 1536 MB, 900 s, modified 2026-12-17T07:59:03.000+0000
- `07:59:09` ✅ schedule justhodl-risk-reward-daily cron(48 23 * * ? *) ENABLED
## 2. runs

- `07:59:10` ✗ run 1 failed: {"errorMessage": "risk engine list has no S&P 500 fund", "errorType": "RuntimeError", "requestId": "e6c398d1-e17f-490a-a9e2-aac0a09caeba", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 499, in lambda_handler\n    return run(event, context)\n", "  File \"/var/task/lambda_function.py\", line 369, in run\n    raise RuntimeError(\"risk engine list has no S&P 500 fund\")\n"]}
- `07:59:10` START RequestId: e6c398d1-e17f-490a-a9e2-aac0a09caeba Version: $LATEST
[ERROR] RuntimeError: risk engine list has no S&P 500 fund
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 499, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 369, in run
    raise RuntimeError("risk engine list has no S&P 500 fund")
END RequestId: e6c398d1-e17f-490a-a9e2-aac0a09caeba
REPORT RequestId: e6c398d1-e17f-490a-a9e2-aac0a09caeba	Duration: 609.56 ms	Billed Duration: 779 ms	Memory Size: 1536 MB	Max Memory Used: 99 MB	Init Duration: 169.11 ms	
XRAY TraceId: 1-6b23964d-638e6e534823970f6a0ab770	SegmentId: c3b6a43ed8488b88	Sampled: true	


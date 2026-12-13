# ops 7685 - return outlook: deployed, first reading

**Status:** failure  
**Duration:** 26.9s  
**Finished:** 2026-12-13T02:38:20+00:00  

## Error

```
SystemExit: 1
```

## Log
## A. what is deployed

- `02:37:53` justhodl-return-outlook: code of 2026-12-13T01:39:14; 1024 MB, 600 s
- `02:37:53` ✅ deployed code is the repository's
- `02:37:54` ✅ schedule justhodl-return-outlook-daily: cron(40 21 * * ? *) ENABLED
## B. a run by hand

- `02:38:20` run in 26 s
- `02:38:20`   log: START RequestId: cefeee50-de4e-4e36-8af0-596e180d5bf3 Version: $LATEST
- `02:38:20`   log: [fetch] 0 FRED series, S&P 500 504 months (1985-01 to 2026-12); missing ['baa10y (FRED BAA10YM): HTTP Error 429: Too Many Requests', 'gs10 (FRED GS10): HTTP Error 429: Too Many Requests', 'tb3 (FRED TB3MS): HTTP Error 429: Too Many Requests', 'ff (FRED FEDFUNDS): HTTP Error 429: Too Many Requests', 'unrate (FRED UNRATE): HTTP Error 429: Too Many Requests', 'equities (FRED NCBEILQ027S): HTTP Error 
- `02:38:20`   log: [ERROR] RuntimeError: missing inputs: ['baa10y', 'gs10', 'tb3', 'ff', 'unrate', 'equities', 'gdp'] (['baa10y (FRED BAA10YM): HTTP Error 429: Too Many Requests', 'gs10 (FRED GS10): HTTP Error 429: Too Many Requests', 'tb3 (FRED TB3MS): HTTP Error 429: Too Many Requests', 'ff (FRED FEDFUNDS): HTTP Error 429: Too Many Requests', 'unrate (FRED UNRATE): HTTP Error 429: Too Many Requests', 'equities (FR
- `02:38:20`   log: Traceback (most recent call last):
- `02:38:20`   log:   File "/var/task/lambda_function.py", line 255, in lambda_handler
- `02:38:20`   log:     doc, _ = run(s3, dry=bool(event.get("dry")))
- `02:38:20`   log:   File "/var/task/lambda_function.py", line 235, in run
- `02:38:20`   log:     raise RuntimeError("missing inputs: %s (%s)" % (gone, missing))
- `02:38:20`   log: END RequestId: cefeee50-de4e-4e36-8af0-596e180d5bf3
- `02:38:20`   log: REPORT RequestId: cefeee50-de4e-4e36-8af0-596e180d5bf3	Duration: 25599.88 ms	Billed Duration: 25755 ms	Memory Size: 1024 MB	Max Memory Used: 103 MB	Init Duration: 154.25 ms	
- `02:38:20`   log: XRAY TraceId: 1-6b1e0502-477c7add0ff1eb672cf4edd8	SegmentId: dd1f4812662949f7	Sampled: true	
- `02:38:20` ✗ run failed: {"errorMessage": "missing inputs: ['baa10y', 'gs10', 'tb3', 'ff', 'unrate', 'equities', 'gdp'] (['baa10y (FRED BAA10YM): HTTP Error 429: Too Many Requests', 'gs10 (FRED GS10): HTTP Error 429: Too Many Requests', 'tb3 (FRED TB3MS): HTTP Error 429: Too Many Requests', 'ff (FRED FEDFUNDS): HTTP Error 429: Too Many Requests', 'unrate (FRED UNRATE): HTTP Error 429: Too Many Requests', 'equities (FRED NCBEILQ027S): HTTP Error 429: Too Many Requests', 'gdp (FRED GDP): HTTP Error 429: Too Many Requests', 'vix (FRED VIXCLS): HTTP Error 429: Too Many Requests', 'hy (FRED BAMLH0A0HYM2): HTTP Error 429: Too Many Requests'])", "errorType": "RuntimeError", "requestId": "cefeee50-de4e-4e36-8af0-596e180d5bf3", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 255, in lambda_handler\n    doc, _

# ops 7708 - stock compare: deployed, first full run

**Status:** failure  
**Duration:** 74.5s  
**Finished:** 2026-12-13T19:59:38+00:00  

## Error

```
SystemExit: 1
```

## Log
## A. what is deployed

- `19:58:24` justhodl-stock-compare: code of 2026-12-13T19:55:39; 2048 MB, 900 s
- `19:58:24` ✅ deployed code is the repository's
- `19:58:24` ✅ schedule justhodl-stock-compare-daily: cron(40 23 * * ? *) ENABLED
## B. Wikipedia from the function

- `19:58:32` run {"wiki_probe": true, "ticker": "AAPL"} in 8 s
- `19:58:32`   log: START RequestId: 0f88cc9e-9f33-4eee-bace-e9008e0f9f9b Version: $LATEST
- `19:58:32`   log: END RequestId: 0f88cc9e-9f33-4eee-bace-e9008e0f9f9b
- `19:58:32`   log: REPORT RequestId: 0f88cc9e-9f33-4eee-bace-e9008e0f9f9b	Duration: 7164.85 ms	Billed Duration: 7363 ms	Memory Size: 2048 MB	Max Memory Used: 99 MB	Init Duration: 197.64 ms	
- `19:58:32`   log: XRAY TraceId: 1-6b1ef8e0-19ff5df230d51e625907049f	SegmentId: 293621bcc36b2fcd	Sampled: true	
- `19:58:32` ✅ Wikidata tickers mapped 3415 (ambiguous 110); AAPL -> Apple_Inc., 15 days, last [['2026-12-10', 4818], ['2026-12-11', 4476], ['2026-12-12', 4059]]
## C. the full run

- `19:59:38` run {"sample": ["AAPL", "NVDA", "JPM", "INTC", "CRM", "XOM", "PLTR", "HBAN"]} in 66 s
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.052Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.060Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.067Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.069Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.082Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:14.090Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:16.772Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:16.773Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: [WARNING]	2026-12-13T19:59:16.955Z	4bd003df-80ea-4031-9d29-40bb7528cf17	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `19:59:38`   log: END RequestId: 4bd003df-80ea-4031-9d29-40bb7528cf17
- `19:59:38`   log: REPORT RequestId: 4bd003df-80ea-4031-9d29-40bb7528cf17	Duration: 66336.94 ms	Billed Duration: 66337 ms	Memory Size: 2048 MB	Max Memory Used: 2048 MB	Status: error	Error Type: Runtime.OutOfMemory
- `19:59:38`   log: XRAY TraceId: 1-6b1ef8e8-33e8ab3b0bf977c51433854c	SegmentId: d891adbc036d283c	Sampled: true	
- `19:59:38` ✗ run failed: {"errorType": "Runtime.OutOfMemory", "errorMessage": "RequestId: 4bd003df-80ea-4031-9d29-40bb7528cf17 Error: Runtime exited with error: signal: killed"}

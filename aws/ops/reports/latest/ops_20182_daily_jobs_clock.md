- `01:24:03` ✅ boom-signs: cron(45 11 ? * TUE-SAT *) UTC, ENABLED
- `01:24:04` ✅ new-orders: cron(20 15 * * ? *) UTC, ENABLED
**Status:** failure  
**Duration:** 416.5s  
**Finished:** 2027-01-02T01:31:00+00:00  

## Log
- `01:24:05` the scheduler starts them at 01:25:43 UTC
- `01:29:40` ✅ new-orders: done in 188 s
- `01:30:43` ✗ boom-signs: ended without a word
- `01:30:59` boom-signs: Duration: 461284.78 ms Billed Duration: 461285 ms Memory Size: 3008 MB Max Memory Used: 3007 MB Status: error
- `01:30:59` boom-signs | INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `01:30:59` boom-signs | START RequestId: 5d6b3852-1738-41fc-b209-5c21e7dbce8e Version: $LATEST
- `01:30:59` boom-signs | factories and prices: 508 series
- `01:30:59` boom-signs | stocks 16640, industries 144, months 349 (1997-12 to 2026-12), 12 s
- `01:30:59` boom-signs | prices done, 23 s
- `01:30:59` boom-signs | statements of 13878 of 15069 stocks, 168 s
- `01:30:59` boom-signs | asked 265, never there: 24, kept from before: m3:AANMTI m3:ABTPNO m3:ABTPUO m3:ABTPVS m3:ABTPTI m3:ACMSNO ppi:steel_old ppi:fabmetal ppi:machinery ppi:consmach ppi:elecequip
- `01:30:59` boom-signs | kept 749 series, 218 s
- `01:30:59` boom-signs | kept 2.8 MB, 248 s
- `01:30:59` boom-signs | END RequestId: 3a6b384d-9697-4354-96c9-b708785ef360
- `01:30:59` boom-signs | REPORT RequestId: 3a6b384d-9697-4354-96c9-b708785ef360	Duration: 461284.78 ms	Billed Duration: 461285 ms	Memory Size: 3008 MB	Max Memory Used: 3007 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b384dc8-5652a9f125134e951ac48f71	SegmentId: 48
- `01:30:59` boom-signs | 12960 stocks ever worth $150 million or more, 10 s
- `01:30:59` ✅ data/boom-signs.json: 18653 values (were 18653), 100.0% the same; stamps ['2027-01-01T19:06:00Z', '2026-12-31']; first others []
- `01:30:59` new-orders: Duration: 188226.80 ms Billed Duration: 188329 ms Memory Size: 1024 MB Max Memory Used: 502 MB Init Duration: 101.24 ms
- `01:30:59` ✅ data/new-orders.json: 8716 values (were 8716), 100.0% the same; stamps ['2027-01-02T01:29:12Z', '2026-12']; first others ['/generated_at', '/sources/taiwan/ok']
- `01:31:00` ✅ data/new-orders/history.json: 40049 values (were 40049), 100.0% the same; stamps ['2027-01-02T01:29:12Z']; first others ['/generated_at']

# ops 8301 - Wednesday freshness triage

**Status:** success  
**Duration:** 127.8s  
**Finished:** 2026-12-16T09:45:17+00:00  

## Data

| peeked | recent |
|---|---|
| 400 | 0 |

## Log
## justhodl-early-warning

- `09:43:10` schedule justhodl-early-warning-daily ENABLED cron(30 4 * * ? *) UTC input={}
- `09:43:10` Invocations by day: 12-12=1, 12-13=2, 12-14=1, 12-15=1
- `09:43:11` Errors by day: 12-12=0, 12-13=0, 12-14=0, 12-15=0
- `09:43:14` X 12-13 04:30:46 [early-warning] bank-funding not read: status 429
- `09:43:14` X 12-13 04:30:55 [early-warning] business-formation: US likely-employer business applications, 2026-11: 2.48% on the year (3 months); fastest: Finance and insurance 22.41%, Retail trade 14.47%, Management of companies 12.24%
- `09:43:14` X 12-13 04:32:00 [early-warning] {"waiting": [], "ok": true, "engine": "justhodl-early-warning", "version": "1.1.1", "dry_run": false, "at": "2026-12-13T04:30:46Z", "sections_ok": 12, "sections": 13, "flags": {"alert": 0, "warn": 2, "boom": 5}, "problems": ["bank-funding: status 429"], "requests": 28, "written": 10,
- `09:43:14` last stream $LATEST]92060c1da62746d9b2fbdd4a5f812fe8
- `09:43:14`   12-16 04:30:45 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:43:14`   12-16 04:30:45 START RequestId: 986b2213-c882-4af6-8f18-79fce1337efa Version: $LATEST
- `09:43:14`   12-16 04:30:52 [early-warning] bank-funding: US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `09:43:14`   12-16 04:31:14 [early-warning] global-liquidity: Dollar credit to non-banks outside the US: $15143.76bn, 8.05% on the year (2026-Q2); to emerging economies 8.71%
- `09:43:14`   12-16 04:31:19 [early-warning] china-fx: China's banks, 2026-11: bought $288.1bn of FX from clients and sold $234.9bn (net 53.2)
- `09:43:14`   12-16 04:31:19 [early-warning] reserves: Dollar share of allocated world FX reserves: 56.7% (2026-Q2), -0.24 points on the year
- `09:43:14`   12-16 04:31:21 [early-warning] business-formation: US likely-employer business applications, 2026-11: 2.48% on the year (3 months); fastest: Finance and insurance 22.41%, Retail trade 14.47%, Management of companies 12.24%
- `09:43:14`   12-16 04:31:29 [early-warning] machinery-orders: Japan machinery orders, 2026-10: core private 13.71% on the year (3 months), overseas 44.29%
- `09:43:14`   12-16 04:31:29 [early-warning] private-raises: Form D, 2026-Q3: 10291 new private-offering notices (14.71% on the year); fastest-growing: Manufacturing 75.86%, Computers 71.43%, Other Energy 48.28%
- `09:43:14`   12-16 04:31:33 [early-warning] oil-flows: JODI crude, 2026-09: reporting producers -5.33% on the year, exports -8.57%, Asian buyers' imports -6.37%
- `09:43:14`   12-16 04:31:57 [early-warning] bankruptcies: US bankruptcy filings, quarter to 2026-Q3: 161445.0 total, 8.48% on the year
- `09:43:14`   12-16 04:31:59 [early-warning] earthquakes: 118 earthquakes of M4.5+ this week; 0 of M6+; 0 near an exposure zone
- `09:43:14`   12-16 04:32:07 [early-warning] disasters: 4 orange or red disaster alerts in 30 days (0 red)
- `09:43:14`   12-16 04:32:08 [early-warning] cyber: 47 vulnerabilities newly seen exploited in 30 days (33 the 30 before; 2 used in ransomware)
- `09:43:14`   12-16 04:32:10 [early-warning] internet-outages: 3 internet outages recorded in the past week (1 still going); 0 in watched countries; causes: unknown 2, software 1
- `09:43:14`   12-16 04:32:10 [early-warning] {"waiting": [], "ok": true, "engine": "justhodl-early-warning", "version": "1.2.0", "dry_run": false, "at": "2026-12-16T04:30:46Z", "sections_ok": 13, "sections": 13, "flags": {"alert": 0, "warn": 2, "boom": 5}, "problems": [], "requests": 25, "written": 13, "seco
- `09:43:14`   12-16 04:32:10 END RequestId: 986b2213-c882-4af6-8f18-79fce1337efa
- `09:43:14`   12-16 04:32:10 REPORT RequestId: 986b2213-c882-4af6-8f18-79fce1337efa	Duration: 85387.75 ms	Billed Duration: 85565 ms	Memory Size: 1024 MB	Max Memory Used: 151 MB	Init Duration: 177.19 ms	
XRAY TraceId: 1-6b2213f5-6bc92118598d65263bbf5175	SegmentId: 13f8ce1e821eb099	Sampled: true
## justhodl-symdir

- `09:43:14` schedule justhodl-symdir-ustbank ENABLED cron(33 23 ? * MON-FRI *) UTC input={"mode":"ustbank"}
- `09:43:14` schedule justhodl-symdir-build ENABLED cron(40 5 * * ? *) UTC input={"mode":"build"}
- `09:43:14` schedule justhodl-symdir-codelists ENABLED cron(11 14 ? * MON-FRI *) UTC input={"mode": "codelists", "fanout": {"ecb": 1, "eurostat": 4}}
- `09:43:14` schedule justhodl-symdir-fredfresh ENABLED cron(31 23 * * ? *) UTC input={"mode":"fredfresh","limit":400}
- `09:43:14` schedule justhodl-symdir-fredupdates ENABLED cron(12 14 ? * MON-FRI *) UTC input={"mode":"fredupdates"}
- `09:43:14` schedule justhodl-symdir-warm ENABLED cron(13 14 ? * MON-FRI *) UTC input={"mode":"warm"}
- `09:43:14` schedule justhodl-symdir-titles ENABLED cron(32 23 * * ? *) UTC input={"mode":"titles"}
- `09:43:15` Invocations by day: 12-12=26574, 12-13=32634, 12-14=14772, 12-15=42361
- `09:43:15` Errors by day: 12-12=0, 12-13=5, 12-14=0, 12-15=0
- `09:43:44` ERR 12-13 21:35:39 REPORT RequestId: cbb3c09d-d568-4add-a55e-3f8a0ed002ce	Duration: 42742.83 ms	Billed Duration: 44092 ms	Memory Size: 6144 MB	Max Memory Used: 6144 MB	Init Duration: 1348.45 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f0f7f-2f6edca948b2566432ef4a01	SegmentId: 42d5d21853e47923	S
- `09:43:44` ERR 12-13 21:36:30 REPORT RequestId: 6bbe3b7e-97d5-45ad-9b52-6e37c12f2e10	Duration: 50995.87 ms	Billed Duration: 50996 ms	Memory Size: 6144 MB	Max Memory Used: 6144 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f0fab-62a08a6a7e4932040970afe9	SegmentId: b424f36b9f2386e1	Sampled: true
- `09:43:44` ERR 12-13 21:36:54 REPORT RequestId: e3f05031-8b1f-44fc-be5c-e131651d17ae	Duration: 118737.17 ms	Billed Duration: 118738 ms	Memory Size: 6144 MB	Max Memory Used: 6144 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f0f7f-3e92c4a6418a428665cab8c2	SegmentId: 6fabe047c3cd7fb1	Sampled: true
- `09:43:44` ERR 12-13 21:37:43 REPORT RequestId: 98469a5e-dc21-4e0c-b3f7-31e88f6e9e75	Duration: 168545.58 ms	Billed Duration: 168546 ms	Memory Size: 6144 MB	Max Memory Used: 6144 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f0f7f-6b4ed9a559abf0962ea21da9	SegmentId: 63ae045f288af0e7	Sampled: true
- `09:43:44` ERR 12-13 21:39:28 REPORT RequestId: 966f27a0-6cd9-4594-a7f7-64ab9ad864bb	Duration: 177542.68 ms	Billed Duration: 177543 ms	Memory Size: 6144 MB	Max Memory Used: 6144 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f0fde-0702cc27511366d01221cab4	SegmentId: 04a700d18a265eef	Sampled: true
- `09:44:56` last stream $LATEST]9ffeeef552b640a2aafc57bb25e8527f
- `09:44:56`   12-16 09:23:53 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:44:56`   12-16 09:23:55 START RequestId: af683af4-5576-4279-9196-edae8a11b66a Version: $LATEST
- `09:44:56`   12-16 09:23:55 END RequestId: af683af4-5576-4279-9196-edae8a11b66a
- `09:44:56`   12-16 09:23:55 REPORT RequestId: af683af4-5576-4279-9196-edae8a11b66a	Duration: 127.22 ms	Billed Duration: 1392 ms	Memory Size: 6144 MB	Max Memory Used: 215 MB	Init Duration: 1264.33 ms	
XRAY TraceId: 1-6b2258aa-7eb54da43b2b36da060fb575	SegmentId: 437103a4b05e08ac	Sampled: true
- `09:44:56`   12-16 09:32:05 START RequestId: b6cc00c1-217c-49ec-8124-638487f6b6cd Version: $LATEST
- `09:44:56`   12-16 09:32:05 END RequestId: b6cc00c1-217c-49ec-8124-638487f6b6cd
- `09:44:56`   12-16 09:32:05 REPORT RequestId: b6cc00c1-217c-49ec-8124-638487f6b6cd	Duration: 93.98 ms	Billed Duration: 94 ms	Memory Size: 6144 MB	Max Memory Used: 215 MB	
XRAY TraceId: 1-6b225a95-5034b1b06e875c2479e6a331	SegmentId: c58089da69e045b2	Sampled: true
- `09:44:56`   12-16 09:40:32 START RequestId: c17be7e4-3c34-47c4-af11-2a63a49400a8 Version: $LATEST
- `09:44:56`   12-16 09:40:32 END RequestId: c17be7e4-3c34-47c4-af11-2a63a49400a8
- `09:44:56`   12-16 09:40:32 REPORT RequestId: c17be7e4-3c34-47c4-af11-2a63a49400a8	Duration: 142.97 ms	Billed Duration: 143 ms	Memory Size: 6144 MB	Max Memory Used: 217 MB	
XRAY TraceId: 1-6b225c90-7912e7d816de6fad500577aa	SegmentId: 71fe3e87f640dc63	Sampled: true
## justhodl-port-cargo

- `09:44:57` schedule justhodl-port-cargo-daily ENABLED cron(40 12 * * ? *) UTC input=
- `09:44:57` Invocations by day: 12-12=1, 12-13=1, 12-14=3, 12-15=7
- `09:44:57` Errors by day: 12-12=0, 12-13=0, 12-14=3, 12-15=7
- `09:44:59` ERR 12-14 12:40:40 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:44:59` ERR 12-14 12:41:43 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:44:59` ERR 12-14 12:43:39 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:45:00` ERR 12-15 10:19:52 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 10:48:31 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 10:57:56 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 11:08:18 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 12:44:50 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 12:50:09 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` ERR 12-15 12:56:26 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:45:00` last stream $LATEST]e8f4f4a7b57f4fe0b8cbcc8ae1f195a9
- `09:45:00`   12-15 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:45:00`   12-15 12:40:38 START RequestId: b86b2135-20de-4769-8641-05dcf4339274 Version: $LATEST
- `09:45:00`   12-15 12:40:41 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:45:00`   12-15 12:41:43 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:45:00`   12-15 12:42:45 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:45:00`   12-15 12:43:48 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:45:00`   12-15 12:44:50 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:45:00`   12-15 12:44:50 END RequestId: b86b2135-20de-4769-8641-05dcf4339274
- `09:45:00`   12-15 12:44:50 REPORT RequestId: b86b2135-20de-4769-8641-05dcf4339274	Duration: 252396.87 ms	Billed Duration: 253077 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 679.82 ms	
XRAY TraceId: 1-6b213545-795814c610e833dd2d6dcf68	SegmentId: 429416c47af177e4	Sampled: true
- `09:45:00`   12-15 12:45:57 START RequestId: b86b2135-20de-4769-8641-05dcf4339274 Version: $LATEST
- `09:45:00`   12-15 12:46:00 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:45:00`   12-15 12:47:02 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:45:00`   12-15 12:48:05 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:45:00`   12-15 12:49:07 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:45:00`   12-15 12:50:09 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:45:00`   12-15 12:50:09 END RequestId: b86b2135-20de-4769-8641-05dcf4339274
- `09:45:00`   12-15 12:50:09 REPORT RequestId: b86b2135-20de-4769-8641-05dcf4339274	Duration: 252135.90 ms	Billed Duration: 252136 ms	Memory Size: 1536 MB	Max Memory Used: 218 MB	
XRAY TraceId: 1-6b213545-795814c610e833dd2d6dcf68	SegmentId: cd406da5c9d13e75	Sampled: true
- `09:45:00`   12-15 12:52:14 START RequestId: b86b2135-20de-4769-8641-05dcf4339274 Version: $LATEST
- `09:45:00`   12-15 12:52:16 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:45:00`   12-15 12:53:19 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:45:00`   12-15 12:54:21 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:45:00`   12-15 12:55:23 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:45:00`   12-15 12:56:26 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:45:00`   12-15 12:56:26 END RequestId: b86b2135-20de-4769-8641-05dcf4339274
- `09:45:00`   12-15 12:56:26 REPORT RequestId: b86b2135-20de-4769-8641-05dcf4339274	Duration: 252118.03 ms	Billed Duration: 252119 ms	Memory Size: 1536 MB	Max Memory Used: 247 MB	
XRAY TraceId: 1-6b213545-795814c610e833dd2d6dcf68	SegmentId: 7abe7a3346b8e6c3	Sampled: true
## justhodl-central-banks

- `09:45:00` schedule justhodl-central-banks-daily ENABLED cron(12 7 * * ? *) UTC input={}
- `09:45:01` Invocations by day: 12-14=3, 12-15=1
- `09:45:01` Errors by day: 12-14=0, 12-15=0
- `09:45:02` last stream $LATEST]6350dd6565dc40b09468ddde0a7c3039
- `09:45:02`   12-16 07:12:32 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:02`   12-16 07:12:32 START RequestId: 666b2239-c0fa-4089-9c2a-e7300b452576 Version: $LATEST
- `09:45:02`   12-16 07:12:45 END RequestId: 666b2239-c0fa-4089-9c2a-e7300b452576
- `09:45:02`   12-16 07:12:45 REPORT RequestId: 666b2239-c0fa-4089-9c2a-e7300b452576	Duration: 12609.21 ms	Billed Duration: 12761 ms	Memory Size: 1024 MB	Max Memory Used: 188 MB	Init Duration: 151.73 ms	
XRAY TraceId: 1-6b2239e0-012517c11e7d2ed77b2de289	SegmentId: ed132b3539762f6f	Sampled: true
## justhodl-miss-detector

- `09:45:02` Invocations by day: 12-12=1, 12-13=1, 12-14=1, 12-15=1
- `09:45:03` Errors by day: 12-12=0, 12-13=0, 12-14=0, 12-15=0
- `09:45:03` ERR 12-13 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:03` ERR 12-13 01:00:11 [miss] telegram fail: HTTP Error 401: Unauthorized
- `09:45:04` ERR 12-14 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:04` ERR 12-14 01:00:11 [miss] telegram fail: HTTP Error 401: Unauthorized
- `09:45:04` ERR 12-15 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:04` ERR 12-15 01:00:05 [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `09:45:04` ERR 12-15 01:00:05 [miss] http_get fail https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-14?adjusted=true&apiKey=zvEY_KYYMHoAN0JqY7n2Ze6q0kBuJX_d: HTTP Error 403: Forbidden
- `09:45:05` ERR 12-16 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:05` ERR 12-16 01:00:05 [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `09:45:05` ERR 12-16 01:00:05 [miss] http_get fail https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-15?adjusted=true&apiKey=zvEY_KYYMHoAN0JqY7n2Ze6q0kBuJX_d: HTTP Error 403: Forbidden
- `09:45:05` last stream $LATEST]6495927ec4cd414292af3977f67a7a15
- `09:45:05`   12-16 01:00:04 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:05`   12-16 01:00:04 START RequestId: 4cf132da-282a-474f-84dc-5e117a6da38e Version: $LATEST
- `09:45:05`   12-16 01:00:05 [miss] target_date=2026-12-15  prev_date=2026-12-14
- `09:45:05`   12-16 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:05`   12-16 01:00:05 [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `09:45:05`   12-16 01:00:05 [miss] http_get fail https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-15?adjusted=true&apiKey=zvEY_KYYMHoAN0JqY7n2Ze6q0kBuJX_d: HTTP Error 403: Forbidden
- `09:45:05`   12-16 01:00:05 [miss] no bars for 2026-12-15 — skipping
- `09:45:05`   12-16 01:00:05 END RequestId: 4cf132da-282a-474f-84dc-5e117a6da38e
- `09:45:05`   12-16 01:00:05 REPORT RequestId: 4cf132da-282a-474f-84dc-5e117a6da38e	Duration: 626.13 ms	Billed Duration: 929 ms	Memory Size: 1024 MB	Max Memory Used: 98 MB	Init Duration: 302.14 ms	
XRAY TraceId: 1-6b21e294-56e250270fc414a314e488f5	SegmentId: 346f201f30e05d85	Sampled: true
## justhodl-world-uncertainty-index

- `09:45:05` schedule justhodl-world-uncertainty-index-daily ENABLED cron(20 2 ? * MON,THU *) UTC input={}
- `09:45:06` Invocations by day: 12-13=1
- `09:45:06` Errors by day: 12-13=0
- `09:45:07` last stream $LATEST]991854697a4849248ba311817c01ee45
- `09:45:07`   12-14 02:20:08 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:07`   12-14 02:20:08 START RequestId: 6b6b1f52-50cd-46c1-8f28-a15e727c8c89 Version: $LATEST
- `09:45:07`   12-14 02:20:27 {"ok": true, "slug": "world-uncertainty-index", "hot_bytes": 1659841, "n_series": 441, "n_points": 91425, "as_of": "2026-09-30", "raw_files": 1, "generated_at": "2026-12-14T02:20:10+00:00", "elapsed_s": 18.3}
- `09:45:07`   12-14 02:20:27 END RequestId: 6b6b1f52-50cd-46c1-8f28-a15e727c8c89
- `09:45:07`   12-14 02:20:27 REPORT RequestId: 6b6b1f52-50cd-46c1-8f28-a15e727c8c89	Duration: 18295.94 ms	Billed Duration: 18455 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	Init Duration: 159.05 ms	
XRAY TraceId: 1-6b1f5258-2303fd2f122e2db44f0f3572	SegmentId: 28bb4f386496679c	Sampled: true
## justhodl-fragile-states-index

- `09:45:07` schedule justhodl-fragile-states-index-daily ENABLED cron(50 2 ? * MON *) UTC input={}
- `09:45:08` Invocations by day: 12-13=1
- `09:45:08` Errors by day: 12-13=0
- `09:45:09` last stream $LATEST]8b8780389d424e7aaf70e3ca3fafd5a6
- `09:45:09`   12-14 02:50:28 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:09`   12-14 02:50:28 START RequestId: 9a6b1f59-5832-4fc1-acf3-4d02f0d34277 Version: $LATEST
- `09:45:09`   12-14 02:50:38 {"ok": true, "slug": "fragile-states-index", "hot_bytes": 190290, "n_series": 187, "n_points": 3170, "as_of": "2023-12-31", "raw_files": 18, "generated_at": "2026-12-14T02:50:31+00:00", "elapsed_s": 9.6}
- `09:45:09`   12-14 02:50:38 END RequestId: 9a6b1f59-5832-4fc1-acf3-4d02f0d34277
- `09:45:09`   12-14 02:50:38 REPORT RequestId: 9a6b1f59-5832-4fc1-acf3-4d02f0d34277	Duration: 9630.81 ms	Billed Duration: 9778 ms	Memory Size: 1024 MB	Max Memory Used: 100 MB	Init Duration: 146.28 ms	
XRAY TraceId: 1-6b1f5974-06a866dd73cc847505dd5ffe	SegmentId: 867f5413da39f7ce	Sampled: true
## justhodl-worldbank-wgi

- `09:45:09` schedule justhodl-worldbank-wgi-daily ENABLED cron(5 3 ? * MON *) UTC input={}
- `09:45:10` Invocations by day: 12-13=1
- `09:45:10` Errors by day: 12-13=0
- `09:45:11` last stream $LATEST]838e3e61e85e450b929bb10c6407fc37
- `09:45:11`   12-14 03:05:14 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:11`   12-14 03:05:14 START RequestId: 546b1f5c-dc7e-4a46-a4d8-89b711caba69 Version: $LATEST
- `09:45:11`   12-14 03:06:02 {"ok": true, "slug": "worldbank-wgi", "hot_bytes": 1120719, "n_series": 1284, "n_points": 30974, "as_of": "2023-12-31", "raw_files": 1, "generated_at": "2026-12-14T03:05:18+00:00", "elapsed_s": 48.1}
- `09:45:11`   12-14 03:06:02 END RequestId: 546b1f5c-dc7e-4a46-a4d8-89b711caba69
- `09:45:11`   12-14 03:06:02 REPORT RequestId: 546b1f5c-dc7e-4a46-a4d8-89b711caba69	Duration: 48088.47 ms	Billed Duration: 48244 ms	Memory Size: 1024 MB	Max Memory Used: 118 MB	Init Duration: 155.28 ms	
XRAY TraceId: 1-6b1f5cea-47ea1e2676bb78db1db9b5d6	SegmentId: d91d7f9cadc6d3bc	Sampled: true
## documents

- `09:45:12` data/early-warning/bank-funding.json written 2026-12-14 00:27:02+00:00 size 5887 {"generated_at": "2026-12-14T00:26:56Z", "as_of": "2026-Q3"}
- `09:45:12` data/early-warning/business-formation.json written 2026-12-14 04:31:04+00:00 size 28734 {"generated_at": "2026-12-14T04:30:46Z", "as_of": "2026-11"}
- `09:45:12` data/symdir/fred-titles.json written 2026-12-14 01:22:12+00:00 size 526527 {}
- `09:45:12` data/central-banks.json written 2026-12-16 07:12:45+00:00 size 35949 {"as_of": "2026-12-10"}
- `09:45:13` data/central-banks/_state.json written 2026-12-16 07:12:45+00:00 size 174 {"as_of": "2026-12-10"}
- `09:45:13` data/miss-summary.json written 2026-12-14 01:00:10+00:00 size 867 {"generated_at": "2026-12-14T01:00:08.328243+00:00"}
- `09:45:13` data/world-uncertainty-index.json written 2026-12-14 02:20:27+00:00 size 1659841 {"generated_at": "2026-12-14T02:20:10+00:00", "as_of": "2026-09-30"}
- `09:45:13` data/fragile-states-index.json written 2026-12-14 02:50:39+00:00 size 190290 {"generated_at": "2026-12-14T02:50:31+00:00", "as_of": "2023-12-31"}
- `09:45:13` data/worldbank-wgi.json written 2026-12-14 03:06:03+00:00 size 1120719 {"generated_at": "2026-12-14T03:05:18+00:00", "as_of": "2023-12-31"}
- `09:45:14` data/port-cargo.json written 2026-12-13 12:41:48+00:00 size 15119951 {"generated_at": "2026-12-13T12:40:37.685707+00:00"}
## dead letters since Dec 12 (peek)


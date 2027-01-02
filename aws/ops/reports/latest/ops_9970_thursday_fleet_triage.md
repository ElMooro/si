# ops 9970 - Thursday fleet triage

**Status:** success  
**Duration:** 96.9s  
**Finished:** 2026-12-17T09:56:00+00:00  

## Data

| peeked | recent |
|---|---|
| 400 | 24 |

## Log
## justhodl-ecb-derived

- `09:54:24` Invocations by day: 12-14=1, 12-15=1, 12-16=3
- `09:54:24` Errors by day: 12-14=0, 12-15=0, 12-16=3
- `09:54:26` last stream $LATEST]f13aeb3de3384407b729259f9abbbfe8
- `09:54:26`   12-16 15:30:19 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:54:26`   12-16 15:30:20 START RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361 Version: $LATEST
- `09:54:26`   12-16 15:31:00 [ecb-derived] ILM/W.U2.C.A050100.U2.EUR err: The read operation timed out
- `09:54:26`   12-16 15:31:44 [ecb-derived] ILM/W.U2.C.A050500.U2.EUR err: The read operation timed out
- `09:54:26`   12-16 15:33:34 [ecb-derived] FM/D.U2.EUR.4F.KR.DFR.LEV err: The read operation timed out
- `09:54:26`   12-16 15:34:26 [ecb-derived] TGB/M.IT.N.A094T.U2.EUR.E err: The read operation timed out
- `09:54:26`   12-16 15:35:06 [ecb-derived] ILM/W.U2.C.A030000.U2.Z06 err: The read operation timed out
- `09:54:26`   12-16 15:35:20 END RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361
- `09:54:26`   12-16 15:35:20 REPORT RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361	Duration: 300000.00 ms	Billed Duration: 300577 ms	Memory Size: 512 MB	Max Memory Used: 98 MB	Init Duration: 576.20 ms	Status: timeout
XRAY TraceId: 1-6b22ae8b-5eee4fa33a0642eb1e5cb50a	SegmentId: 9a8cb16931c3536e	Sampled: true
- `09:54:26`   12-16 15:36:21 START RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361 Version: $LATEST
- `09:54:26`   12-16 15:37:02 [ecb-derived] ILM/W.U2.C.A050100.U2.EUR err: The read operation timed out
- `09:54:26`   12-16 15:41:21 END RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361
- `09:54:26`   12-16 15:41:21 REPORT RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361	Duration: 300000.00 ms	Billed Duration: 300000 ms	Memory Size: 512 MB	Max Memory Used: 101 MB	Status: timeout
XRAY TraceId: 1-6b22ae8b-5eee4fa33a0642eb1e5cb50a	SegmentId: a68ece30d6d57782	Sampled: true
- `09:54:26`   12-16 15:43:09 START RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361 Version: $LATEST
- `09:54:26`   12-16 15:45:41 [ecb-derived] IRS/M.FR.L.L40.CI.0000.EUR.N.Z err: The read operation timed out
- `09:54:26`   12-16 15:47:37 [ecb-derived] BSI/M.U2.Y.V.M10.X.I.U2.2300.Z01.A err: The read operation timed out
- `09:54:26`   12-16 15:48:09 END RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361
- `09:54:26`   12-16 15:48:09 REPORT RequestId: 4cb15012-e606-4a1a-8899-f4c9ccf50361	Duration: 300000.00 ms	Billed Duration: 300000 ms	Memory Size: 512 MB	Max Memory Used: 101 MB	Status: timeout
XRAY TraceId: 1-6b22ae8b-5eee4fa33a0642eb1e5cb50a	SegmentId: 92a7e42281a432d1	Sampled: true
## justhodl-equity-research

- `09:54:26` Invocations by day: 12-14=76, 12-15=137, 12-16=113
- `09:54:26` Errors by day: 12-14=0, 12-15=0, 12-16=0
- `09:54:27` ERR 12-14 10:25:17 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 10:25:17 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 10:25:17 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 10:25:17 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 11:12:18 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 11:12:18 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/003550.KS - refused here
- `09:54:27` ERR 12-14 11:12:18 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 11:12:18 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/003550.KS - refused here
- `09:54:27` ERR 12-14 11:21:01 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/012330.KS - refused here
- `09:54:27` ERR 12-14 11:21:15 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/4478.T - refused here
- `09:54:27` ERR 12-14 11:21:17 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 11:21:17 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/4478.T - refused here
- `09:54:27` ERR 12-14 12:10:13 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 12:10:13 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 12:10:13 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 12:10:13 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 13:31:53 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 13:31:53 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 13:31:53 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 13:31:53 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 14:01:10 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 14:01:10 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 14:01:13 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:27` ERR 12-14 14:01:13 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:54:27` ERR 12-14 14:08:54 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:28` last stream $LATEST]edc9fa1308084ffe82866fc632e9634d
- `09:54:28`   12-17 08:00:58 REPORT RequestId: 2565dcf7-ccae-47f9-b477-4d6878cb31b9	Duration: 3312.66 ms	Billed Duration: 3313 ms	Memory Size: 1024 MB	Max Memory Used: 287 MB	
XRAY TraceId: 1-6b2396b7-284f49af2676f0ca3686fcb8	SegmentId: 74ac5437793ec9cf	Sampled: true
- `09:54:28`   12-17 08:00:58 START RequestId: 7e22557c-25fe-408e-807f-ec6ca92aaad9 Version: $LATEST
- `09:54:28`   12-17 08:00:58 [research] fetching XOM
- `09:54:28`   12-17 08:00:59 [fmp-bankfirst] hits=183 own=0 stale=8 misses=155 unshaped=24 passthrough=57 bypassed=0 errors=0 bank_time=12.2s
- `09:54:28`   12-17 08:00:59 [fmp_get] sec-filings → HTTP 404
- `09:54:28`   12-17 08:00:59 [fmp_get] stock-news → HTTP 404
- `09:54:28`   12-17 08:00:59 [fmp_get] stock-split → HTTP 404
- `09:54:28`   12-17 08:00:59 [research] 40/43 endpoints returned data
- `09:54:28`   12-17 08:01:00 [peers] fetched detail for 1 peers
- `09:54:28`   12-17 08:01:00 [transcript] XOM Q3 2026 (2026-10-30) — 54376 chars full, 16042 sent to Claude
- `09:54:28`   12-17 08:01:00 [polygon_get] v3/snapshot/options/XOM → HTTP 403
- `09:54:28`   12-17 08:01:01 [claude] 394 chars in 0.08s · parsed 5 top-level keys
- `09:54:28`   12-17 08:01:01 [cache] WROTE equity-research/XOM.json
- `09:54:28`   12-17 08:01:01 [history] WROTE equity-research-history/2026-12-17/XOM.json
- `09:54:28`   12-17 08:01:01 END RequestId: 7e22557c-25fe-408e-807f-ec6ca92aaad9
- `09:54:28`   12-17 08:01:01 REPORT RequestId: 7e22557c-25fe-408e-807f-ec6ca92aaad9	Duration: 2389.87 ms	Billed Duration: 2390 ms	Memory Size: 1024 MB	Max Memory Used: 292 MB	
XRAY TraceId: 1-6b2396ba-1e497c600c56f5986829907c	SegmentId: c3687bbb955e0647	Sampled: true
- `09:54:28`   12-17 08:01:01 START RequestId: 0b82dfb7-5258-49a2-895f-f6e36619657d Version: $LATEST
- `09:54:28`   12-17 08:01:01 [research] fetching SPY
- `09:54:28`   12-17 08:01:02 [fmp_get] stock-news → HTTP 404
- `09:54:28`   12-17 08:01:02 [fmp-bankfirst] hits=194 own=0 stale=8 misses=196 unshaped=36 passthrough=65 bypassed=0 errors=0 bank_time=13.4s
- `09:54:28`   12-17 08:01:02 [fmp_get] sec-filings → HTTP 404
- `09:54:28`   12-17 08:01:02 [fmp_get] stock-split → HTTP 404
- `09:54:28`   12-17 08:01:03 [research] 14/43 endpoints returned data
- `09:54:28`   12-17 08:01:05 [peers] fetched detail for 1 peers
- `09:54:28`   12-17 08:01:05 [polygon_get] v3/snapshot/options/SPY → HTTP 403
- `09:54:28`   12-17 08:01:05 [claude] 394 chars in 0.08s · parsed 5 top-level keys
- `09:54:28`   12-17 08:01:05 [cache] WROTE equity-research/SPY.json
- `09:54:28`   12-17 08:01:05 [history] WROTE equity-research-history/2026-12-17/SPY.json
- `09:54:28`   12-17 08:01:05 END RequestId: 0b82dfb7-5258-49a2-895f-f6e36619657d
- `09:54:28`   12-17 08:01:05 REPORT RequestId: 0b82dfb7-5258-49a2-895f-f6e36619657d	Duration: 4074.09 ms	Billed Duration: 4075 ms	Memory Size: 1024 MB	Max Memory Used: 294 MB	
XRAY TraceId: 1-6b2396bd-1cb541634492ca685f943f4d	SegmentId: 0b97926d479b34f1	Sampled: true
## justhodl-port-cargo

- `09:54:28` schedule justhodl-port-cargo-daily ENABLED cron(40 12 * * ? *) UTC input=
- `09:54:28` Invocations by day: 12-14=3, 12-15=7, 12-16=3
- `09:54:28` Errors by day: 12-14=3, 12-15=7, 12-16=3
- `09:54:29` ERR 12-14 12:40:40 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:54:29` ERR 12-14 12:41:43 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:54:29` ERR 12-14 12:43:39 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:54:29` ERR 12-15 10:19:52 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 10:48:31 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 10:57:56 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 11:08:18 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 12:44:50 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 12:50:09 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:29` ERR 12-15 12:56:26 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:30` ERR 12-16 12:41:36 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:30` ERR 12-16 12:43:57 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:30` ERR 12-16 12:46:55 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
- `09:54:30` last stream $LATEST]61c72e7089b84ac0a8953894b8a3a34e
- `09:54:30`   12-16 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:54:30`   12-16 12:40:37 START RequestId: b86b2286-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:54:30`   12-16 12:41:36 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:54:30`   12-16 12:41:36 END RequestId: b86b2286-a0de-4769-8641-05dcf4339274
- `09:54:30`   12-16 12:41:36 REPORT RequestId: b86b2286-a0de-4769-8641-05dcf4339274	Duration: 58490.19 ms	Billed Duration: 59041 ms	Memory Size: 1536 MB	Max Memory Used: 187 MB	Init Duration: 550.06 ms	
XRAY TraceId: 1-6b2286c5-75e018b478b136c720a5f147	SegmentId: 82f9148898003e5f	Sampled: true
- `09:54:30`   12-16 12:42:59 START RequestId: b86b2286-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:54:30`   12-16 12:43:57 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:54:30`   12-16 12:43:57 END RequestId: b86b2286-a0de-4769-8641-05dcf4339274
- `09:54:30`   12-16 12:43:57 REPORT RequestId: b86b2286-a0de-4769-8641-05dcf4339274	Duration: 58454.04 ms	Billed Duration: 58455 ms	Memory Size: 1536 MB	Max Memory Used: 227 MB	
XRAY TraceId: 1-6b2286c5-75e018b478b136c720a5f147	SegmentId: d0b83a029ba6a379	Sampled: true
- `09:54:30`   12-16 12:45:57 START RequestId: b86b2286-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:54:30`   12-16 12:46:55 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
- `09:54:30`   12-16 12:46:55 END RequestId: b86b2286-a0de-4769-8641-05dcf4339274
- `09:54:30`   12-16 12:46:55 REPORT RequestId: b86b2286-a0de-4769-8641-05dcf4339274	Duration: 58646.92 ms	Billed Duration: 58647 ms	Memory Size: 1536 MB	Max Memory Used: 256 MB	
XRAY TraceId: 1-6b2286c5-75e018b478b136c720a5f147	SegmentId: 4c683cab67f8b42b	Sampled: true
## justhodl-miss-detector

- `09:54:30` Invocations by day: 12-14=1, 12-15=1, 12-16=3
- `09:54:30` Errors by day: 12-14=0, 12-15=0, 12-16=0
- `09:54:31` ERR 12-15 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:31` ERR 12-15 01:00:05 [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `09:54:31` ERR 12-15 01:00:05 [miss] http_get fail https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-14?adjusted=true&apiKey=REDACTED HTTP Error 403: Forbidden
- `09:54:31` ERR 12-16 01:00:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:54:31` ERR 12-16 01:00:05 [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `09:54:31` ERR 12-16 01:00:05 [miss] http_get fail https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-15?adjusted=true&apiKey=REDACTED HTTP Error 403: Forbidden
- `09:54:31` ERR 12-16 10:41:18 [miss] telegram fail: HTTPError 401
- `09:54:31` ERR 12-16 10:41:22 [miss] telegram fail: HTTPError 401
- `09:54:32` ERR 12-17 01:00:12 [miss] telegram fail: HTTPError 401
- `09:54:32` last stream $LATEST]d0afcce4c62f43fca74e7506ee8f8442
- `09:54:32`   12-17 01:00:04 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:54:32`   12-17 01:00:05 START RequestId: 17617d17-45cb-467e-b53c-d4fb28ceffbf Version: $LATEST
- `09:54:32`   12-17 01:00:05 [miss] universe=4954 tickers, ranker=25 tickers
- `09:54:32`   12-17 01:00:05 [miss] target_date=2026-12-16  prev_date=2026-12-15
- `09:54:32`   12-17 01:00:06 [miss] 12655 daily bars for 2026-12-16 from forming: data/warm/polygon-full/today.json.gz (forming bar as of 2026-12-16T21:02:59+00:00)
- `09:54:32`   12-17 01:00:06 [miss] 12780 daily bars for 2026-12-15 from warehouse: data/warm/polygon-full/grouped
- `09:54:32`   12-17 01:00:06 [miss] 12655 target bars, 12780 prev_by_ticker
- `09:54:32`   12-17 01:00:06 [miss] 543 candidates moved ≥5.0%
- `09:54:32`   12-17 01:00:12 [miss] telegram fail: HTTPError 401
- `09:54:32`   12-17 01:00:12 [miss] 2026-12-16: 200 misses / 0 attributed from 543 candidates
- `09:54:32`   12-17 01:00:12 END RequestId: 17617d17-45cb-467e-b53c-d4fb28ceffbf
- `09:54:32`   12-17 01:00:12 REPORT RequestId: 17617d17-45cb-467e-b53c-d4fb28ceffbf	Duration: 7113.76 ms	Billed Duration: 7571 ms	Memory Size: 1024 MB	Max Memory Used: 121 MB	Init Duration: 457.01 ms	
XRAY TraceId: 1-6b233414-65a91beb1ab766754b165a10	SegmentId: 9afbadfa07c58f6d	Sampled: true
## justhodl-symdir

- `09:54:32` schedule justhodl-symdir-ustbank ENABLED cron(33 23 ? * MON-FRI *) UTC input={"mode":"ustbank"}
- `09:54:32` schedule justhodl-symdir-build ENABLED cron(40 5 * * ? *) UTC input={"mode":"build"}
- `09:54:32` schedule justhodl-symdir-codelists ENABLED cron(11 14 ? * MON-FRI *) UTC input={"mode": "codelists", "fanout": {"ecb": 1, "eurostat": 4}}
- `09:54:32` schedule justhodl-symdir-fredfresh ENABLED cron(31 23 * * ? *) UTC input={"mode":"fredfresh","limit":400}
- `09:54:32` schedule justhodl-symdir-fredupdates ENABLED cron(12 14 ? * MON-FRI *) UTC input={"mode":"fredupdates"}
- `09:54:32` schedule justhodl-symdir-warm ENABLED cron(13 14 ? * MON-FRI *) UTC input={"mode":"warm"}
- `09:54:32` schedule justhodl-symdir-titles ENABLED cron(32 23 * * ? *) UTC input={"mode":"titles"}
- `09:54:32` Invocations by day: 12-14=15124, 12-15=42418, 12-16=32896
- `09:54:33` Errors by day: 12-14=0, 12-15=0, 12-16=0
- `09:55:58` last stream $LATEST]f855dc526e5648acace853ea93392550
- `09:55:58`   12-17 09:44:53 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:55:58`   12-17 09:52:09 START RequestId: 2b8cdacb-34a9-4a82-bfe8-2a21e8350fb9 Version: $LATEST
- `09:55:58`   12-17 09:52:09 END RequestId: 2b8cdacb-34a9-4a82-bfe8-2a21e8350fb9
- `09:55:58`   12-17 09:52:09 REPORT RequestId: 2b8cdacb-34a9-4a82-bfe8-2a21e8350fb9	Duration: 241.26 ms	Billed Duration: 1517 ms	Memory Size: 6144 MB	Max Memory Used: 222 MB	Init Duration: 1275.11 ms	
XRAY TraceId: 1-6b23b0c9-7f18627a61444fe5425eb581	SegmentId: 592802097624146f	Sampled: true
- `09:55:58`   12-17 09:52:32 START RequestId: 55bce886-add5-45a8-bb54-149eff6d0dde Version: $LATEST
- `09:55:58`   12-17 09:52:32 END RequestId: 55bce886-add5-45a8-bb54-149eff6d0dde
- `09:55:58`   12-17 09:52:32 REPORT RequestId: 55bce886-add5-45a8-bb54-149eff6d0dde	Duration: 179.40 ms	Billed Duration: 180 ms	Memory Size: 6144 MB	Max Memory Used: 223 MB	
XRAY TraceId: 1-6b23b0e0-7a5bd37f43e633cf4baec5be	SegmentId: 65ab215b55ab5ad8	Sampled: true
- `09:55:58`   12-17 09:53:41 START RequestId: 86144026-f70c-44d9-a1af-391317e24ff7 Version: $LATEST
- `09:55:58`   12-17 09:53:41 END RequestId: 86144026-f70c-44d9-a1af-391317e24ff7
- `09:55:58`   12-17 09:53:41 REPORT RequestId: 86144026-f70c-44d9-a1af-391317e24ff7	Duration: 179.19 ms	Billed Duration: 180 ms	Memory Size: 6144 MB	Max Memory Used: 225 MB	
XRAY TraceId: 1-6b23b125-42d4b64614c5117d041ebdc9	SegmentId: bdd86ce210a89868	Sampled: true
- `09:55:58`   12-17 09:54:17 START RequestId: b4f10554-ea26-43bd-abbc-6f06b322cc3b Version: $LATEST
- `09:55:58`   12-17 09:54:17 END RequestId: b4f10554-ea26-43bd-abbc-6f06b322cc3b
- `09:55:58`   12-17 09:54:17 REPORT RequestId: b4f10554-ea26-43bd-abbc-6f06b322cc3b	Duration: 219.27 ms	Billed Duration: 220 ms	Memory Size: 6144 MB	Max Memory Used: 225 MB	
XRAY TraceId: 1-6b23b148-10677c69204bd7545ce85535	SegmentId: ffe44afd92ca7838	Sampled: true
## equity-research config and throttles

- `09:55:58` reserved concurrency 2
- `09:55:59` timeout 300 memory 1024 last modified 2026-12-11T14:13:45.000+0000
- `09:55:59` Throttles by hour: 15 21=10/1, 15 22=6/1, 15 23=3/1, 16 00=1/1, 16 01=9/1, 16 02=13/1, 16 03=22/1, 16 04=7/1, 16 05=11/1, 16 06=8/1, 16 07=32/1, 16 10=7/1, 16 12=4/1, 16 13=2/1, 16 14=2/1, 16 15=12/1, 16 16=5/1, 16 17=2/1, 16 19=3/1, 16 20=5/1, 16 21=11/1, 16 22=9/1, 16 23=4/1, 17 00=3/1, 17 01=5/1, 17 02=8/1, 17 03=4/1, 17 04=13/1, 17 05=1/1, 17 06=1/1, 17 07=32/1
- `09:55:59` Invocations by hour: 15 21=4/1, 15 22=4/1, 15 23=3/1, 16 00=2/1, 16 01=2/1, 16 02=7/1, 16 03=18/1, 16 04=6/1, 16 05=7/1, 16 06=9/1, 16 07=21/1, 16 10=6/1, 16 12=4/1, 16 13=5/1, 16 14=5/1, 16 15=15/1, 16 16=4/1, 16 17=2/1, 16 19=2/1, 16 20=6/1, 16 21=6/1, 16 22=9/1, 16 23=5/1, 17 00=2/1, 17 01=4/1, 17 02=6/1, 17 03=2/1, 17 04=4/1, 17 05=2/1, 17 06=3/1, 17 07=21/1
- `09:55:59` Errors by hour: 
- `09:55:59` Duration by hour: 15 21=13816/3744, 15 22=14473/4092, 15 23=16095/6253, 16 00=7363/3715, 16 01=8075/4055, 16 02=20415/4117, 16 03=59014/5035, 16 04=19314/3790, 16 05=21471/3657, 16 06=29127/3985, 16 07=59202/5070, 16 10=19115/3597, 16 12=15501/4354, 16 13=20863/4459, 16 14=8583/4363, 16 15=51829/6097, 16 16=15708/4648, 16 17=7623/3982, 16 19=7698/3860, 16 20=21073/5028, 16 21=14062/3892, 16 22=31779/4488, 16 23=17054/3702, 17 00=7727/4125, 17 01=15072/3835, 17 02=37828/11872, 17 03=7280/3774, 17 04=12908/3884, 17 05=7762/3934, 17 06=7189/3567, 17 07=61929/4074
## documents

- `09:55:59` data/ecb-derived.json written 2026-12-15 15:33:09+00:00 size 225829 {"generated_at": "2026-12-15T15:30:20.191328+00:00"}
- `09:56:00` data/port-cargo.json written 2026-12-13 12:41:48+00:00 size 15119951 {"generated_at": "2026-12-13T12:40:37.685707+00:00"}
- `09:56:00` data/miss-summary.json written 2026-12-17 01:00:11+00:00 size 969 {"generated_at": "2026-12-17T01:00:09.030556+00:00"}
- `09:56:00` data/symdir/fred-titles.json written 2026-12-16 23:32:48+00:00 size 526527 {}
- `09:56:00` data/ecb-detail.json written 2026-12-16 11:02:32+00:00 size 18673 {"generated_at": "2026-12-16T11:01:50.221505+00:00"}
- `09:56:00` data/ecb-hist/ciss_ea.json written 2026-12-17 06:00:44+00:00 size 285011 {"generated_at": "2026-12-17T06:00:42.941661+00:00"}
## dead letters since Dec 12 (peek)

- `09:56:00` 12-15 11:08:18 {"ErrorCode": "200", "ErrorMessage": "Whole provider acquisition failed", "RequestID": "dc81b202-9c7e-486b-ab18-f988e5a595ff"} 3fdbe96b body={}
- `09:56:00` 12-15 12:56:26 {"ErrorCode": "200", "ErrorMessage": "Whole provider acquisition failed", "RequestID": "b86b2135-20de-4769-8641-05dcf4339274"} 5f8e8984 body={"version":"0","id":"b86b2135-20de-4769-8641-05dcf4339274","detail-type":"Scheduled Event","source":"aws.scheduler","account":"857687956942","time":"2026-12-15T
- `09:56:00` 12-15 16:00:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6cfbfd1d-4695-4ab0-a3e2-7e0d8c5ede41"} 56b3b6bd body={"version":"0","id":"97dd8e1e-0721-556a-ca3c-980ce05853df","detail-type":"lobbying.crowd_signal","source":"justhodl.lobbying-intel","account":"857687956942","ti
- `09:56:00` 12-15 20:01:02 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "acf5a9a1-bd05-44ea-ae09-1ea2fd421603"} 1f0e6c72 body={"version":"0","id":"b3397ee4-33b7-1d90-8977-b04cea1c2be6","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:56:00` 12-15 20:01:02 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "983c4a94-e59b-46c2-9b81-ead43f7b3f79"} 48c372ff body={"version":"0","id":"540539b4-8184-7619-505f-ba1c6f19f400","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:56:00` 12-16 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "542648a0-6e19-47d8-a800-ef8745b48df1"} 6a72d938 body={"version":"0","id":"c0a9d596-409f-d241-351f-8a8b13649552","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6e858b07-e268-4ac1-afe6-1946c8148473"} bdfe8e12 body={"version":"0","id":"1241691f-7741-a051-dc24-47a986449d39","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6407713d-c137-44cc-a389-92e935e73b06"} b762a003 body={"version":"0","id":"565ff623-c896-d765-ce9a-5998898dda64","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "8f0c6e6c-9b8b-4bf4-9562-90588a3cf24b"} d92044b1 body={"version":"0","id":"bf9feb43-2d11-ada0-4161-6897ce93e8c0","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "206c66e4-9905-42eb-814d-83bad5c14244"} 86708ffd body={"version":"0","id":"a813f65e-d2dd-636e-e331-cee5749e9335","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f98808b9-9342-40e5-88b1-2ba55e2eb617"} ff46b8a8 body={"version":"0","id":"877bc252-3b30-e467-4628-357d7e2987e0","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f5b55c0f-d3b6-4902-9d53-e3d9bc7693a1"} 1916ed92 body={"version":"0","id":"71a35158-f766-f096-7ad0-329231fdc110","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "aaa00ed1-41cd-489c-9e88-104eb754f81b"} 08b220cf body={"version":"0","id":"b91bf85c-ab0b-8660-de9f-82c637bede60","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "30ae3319-662d-4768-8e0e-31d70cafd1a6"} cfdcebee body={"version":"0","id":"ef8cf8ad-f491-5b71-771d-9c68f0479398","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:56:00` 12-16 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "b8b9753d-8b57-4ecd-b261-70c80592829a"} a95fb3f0 body={"version":"0","id":"3a4e8481-7345-f99f-151d-e7ebbb00898d","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "443e1e45-05a4-4c26-bb2f-02b3204db6e7"} 1b32fbbe body={"version":"0","id":"0b1eb177-14ef-0825-d64d-eb3e46a4a196","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "14b27415-b632-4f3b-8553-973c4067d83e"} 3f2df0f9 body={"version":"0","id":"372a0f62-3fe8-7de5-2085-b59dca854ecd","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "d8586bcf-013f-4efa-9e82-685e83b733f7"} 9cb1d2f8 body={"version":"0","id":"732c22ba-f271-3df2-5311-95afadc072d1","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "9d08aa2b-6711-4dac-be4c-3c1bbbd6428b"} b583b6f2 body={"version":"0","id":"f630f93b-7a37-cdb4-be29-51bc17161a6a","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:28 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "dce70058-4744-4821-8af9-b12c26e89647"} 098bf357 body={"version":"0","id":"f02131cf-b8d8-deea-32ba-ac34a742300a","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:28 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0706391e-c39c-4549-a355-28b5e9c90c86"} 3a1635b3 body={"version":"0","id":"2355f6d1-d932-414b-73e1-5036dbe29bbd","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:28 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7c7a1f28-9aae-4b2f-a01a-9957ab7a35fc"} ca400e8b body={"version":"0","id":"e37d597d-9864-59e0-7471-f7af744d1775","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:28 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "75cd4a9d-3a53-468d-b8e9-eec70f908061"} 342e0b03 body={"version":"0","id":"d246b8a5-2d5c-f538-3afd-7317f92cdd82","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:56:00` 12-16 03:28:29 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f47617f5-2990-4ad7-a389-4d8c841f30cd"} b1fd229c body={"version":"0","id":"1327b68d-a7eb-b888-91b5-df01e076bbe1","detail-type":"jhsignal.batch_published","source":"justhodl.jhsignal-bridge","account":"857687956942"

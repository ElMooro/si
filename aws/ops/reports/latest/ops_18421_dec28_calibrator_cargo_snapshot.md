# ops 18421 - opportunity calibrator, port cargo, portfolio snapshot

**Status:** success  
**Duration:** 6.3s  
**Finished:** 2026-12-28T09:56:08+00:00  

## Data

| fn | live | memory | modified | timeout |
|---|---|---|---|---|
| justhodl-opportunity-calibrator | - | 256 | 2026-09-09T03:33:17.000+0000 | 240 |
| justhodl-port-cargo | - | 1536 | 2026-12-25T10:15:34.000+0000 | 780 |
| justhodl-portfolio-snapshot | 25 | 512 | 2026-12-25T22:10:36.000+0000 | 180 |

## Log
## justhodl-opportunity-calibrator

- `09:56:03` x1 first 12-27 14:28: [calib] WARN read data/track-record/snapshots/2026-11-29.json: SSL validation failed for https://justhodl-dashboard-live.s3.amazonaws.com/data/track-record/snapshots/2026-11-29.json [SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol (_ssl.c:1011)
- `09:56:04` run 12-26 14:20 45s
- `09:56:04` run 12-27 14:24 240s ERROR timeout
- `09:56:04` run 12-27 14:29 240s ERROR timeout
- `09:56:04` run 12-27 14:35 240s ERROR timeout
## justhodl-port-cargo

- `09:56:05` x3 first 12-27 12:44: [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (9744 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec.
- `09:56:05` x2 first 12-27 12:44: [ERROR] CaptureError: Whole provider acquisition failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 539, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 297, in run |     result = calculate(module, session) |   File "/var/task/cargo_store.py", line 263, in calculate |     result = module._native_calculation() |   File "/var/task/lambda_function.py", line 529, in _native_calculation |     s3.put_object(Bucket=BUCKET, Key=REDACTED Body=json.dumps(out, default=str).encode(), |   File "/var/task/cargo_store.py", line 167, in put_object |     self.ready() |   File "/var/task/cargo_store.py", line 156, in ready |     raise CaptureError(self.failure)
- `09:56:05` x1 first 12-27 12:56: [ERROR] ValueError: Complete provider query failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 539, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 297, in run |     result = calculate(module, session) |   File "/var/task/cargo_store.py", line 263, in calculate |     result = module._native_calculation() |   File "/var/task/lambda_function.py", line 280, in _native_calculation |     rows, date_fmt = fetch_window(gaps) if schema else ([], None) |   File "/var/task/lambda_function.py", line 230, in fetch_window |     rows, catalog, acquisition = cargo_measurements.acquire(_q, LAYER, at, lambda: 292 - _REQUEST_COUNT) |   File "/var/task/cargo_measurements.py", line 118, in acquire |     rows = complete(DAILY + '/query', "date >= timestamp '%s' AND date <= timestamp '%s'" % 
- `09:56:06` run 12-26 12:42 133s
- `09:56:06` run 12-27 12:44 252s
- `09:56:06` run 12-27 12:49 252s
- `09:56:06` run 12-27 12:56 268s
## justhodl-portfolio-snapshot

- `09:56:08` run 12-27 21:40 2s

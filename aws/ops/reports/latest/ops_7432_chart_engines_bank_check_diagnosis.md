# 7432 - chart engines and the bank's one-day check (read-only)

**Status:** success  
**Duration:** 18.5s  
**Finished:** 2026-12-11T13:49:31+00:00  

## Log
## bank manifest

- `13:49:13` manifest LastModified=2026-12-11T03:13:38+00:00 keys=['engine', 'fields', 'first_session', 'gaps', 'holidays_recorded', 'label', 'last_run', 'last_session', 'layout', 'objects', 'pages', 'phase', 'runs', 'sessions_available', 'sessions_folded', 'sessions_pending', 'tickers', 'updated_at', 'version', 'window_start']
- `13:49:13` manifest: {"engine": "justhodl-polygon-eod", "version": "1.0.0", "updated_at": "2026-12-11T03:13:37+00:00", "phase": "STEADY", "runs": 55, "sessions_available": 1330, "sessions_folded": 1330, "sessions_pending": 0, "first_session": "2021-08-26", "last_session": "2026-12-10", "tickers": 21301, "objects": 21301, "pages": 21301, "window_start": "2021-08-26", "layout": "data/warm/polygon-full/eod/<T>.json.gz", "label": "Polygon grouped-daily sessions (justhodl-polygon-full) transposed per ticker - never LIVE; daily 03:10 UTC after polygon-full 02:29"}
- `13:49:13` manifest.last_run = {"started": "2026-12-11T03:10:35+00:00", "sessions": ["2026-12-10"], "rows": 12682, "tickers_written": 12682, "tickers_unchanged": 0, "unreadable": 0, "steps": [{"step": "fold", "seconds": 0.2, "sessions": 1, "rows": 12682}, {"step": "write", "seconds": 181.9, "tickers": 12682, "unchanged": 0, "left_unwritten": 0, "timed_out": false}]}
- `13:49:13` SPY banked tail: ['2026-12-04', '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11']
- `13:49:13` SPY bank key data/warm/polygon-full/eod/SPY.json.gz LastModified=2026-12-11T03:10:56+00:00
- `13:49:13` AAPL tail: ['2026-12-09', '2026-12-10', '2026-12-11']
- `13:49:13` MSFT tail: ['2026-12-09', '2026-12-10', '2026-12-11']
- `13:49:13` XLK tail: ['2026-12-09', '2026-12-10', '2026-12-11']
## documents

- `13:49:13` data/campaign-scan.json LastModified=2026-12-07T04:05:54+00:00
- `13:49:13` data/stock-volatility.json LastModified=2026-12-07T04:08:47+00:00
- `13:49:14` data/sector-rotation.json LastModified=2026-12-07T18:38:32+00:00
## schedules

- `13:49:14` scheduler justhodl-polygon-bank-daily: cron(41 22 * * ? *) UTC state=ENABLED target=justhodl-polygon-bank
- `13:49:14` scheduler justhodl-stock-volatility-daily: cron(6 4 * * ? *) UTC state=ENABLED target=justhodl-stock-volatility
- `13:49:14` scheduler justhodl-polygon-eod-daily: cron(10 3 * * ? *) UTC state=ENABLED target=justhodl-polygon-eod
- `13:49:14` scheduler justhodl-polygon-full-2h: rate(24 hours) UTC state=ENABLED target=justhodl-polygon-full
- `13:49:15` scheduler justhodl-campaign-scan-daily: cron(2 4 * * ? *) UTC state=ENABLED target=justhodl-campaign-scan
- `13:49:15` events rule justhodl-sector-rotation-6h: cron(12 18 * * ? *) DISABLED
- `13:49:15` events rule justhodl-sector-rotation-hourly: cron(38 18 * * ? *) ENABLED
- `13:49:15` events rule justhodl-sector-rotation-sched: cron(5 21 ? * MON-FRI *) DISABLED
## logs, last 6 days

- `13:49:15` --- justhodl-campaign-scan
- `13:49:16` timeout=900 memory=2048 last_modified=2026-12-06T23:15:16.000+0000
- `13:49:20` 12-06 04:05 campaign-scan 2026-12-04: accumulation 461, bottom 3781, distribution 1415 of 6718 scanned; 2443349 bytes, 208.9s, errors 0
- `13:49:20` 12-07 04:05 campaign-scan 2026-12-04: accumulation 461, bottom 3781, distribution 1415 of 6718 scanned; 2443350 bytes, 210.1s, errors 0
- `13:49:20` 12-08 04:02 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-08 04:03 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-08 04:05 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-09 04:02 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-09 04:03 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-09 04:05 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-10 04:02 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-10 04:03 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-10 04:05 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-11 04:02 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-11 04:03 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-11 04:05 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 589, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 488, in build
    raise Ru
- `13:49:20` 12-09 04:03 REPORT RequestId: b96b18d2-b866-454f-bb67-38a754a7ebe2	Duration: 269.22 ms	Billed Duration: 270 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b18d2ce-3951412271bac4e23204ea80	SegmentId: a4b03c8e8c987497	Sampled: true
- `13:49:20` 12-09 04:05 REPORT RequestId: b96b18d2-b866-454f-bb67-38a754a7ebe2	Duration: 287.36 ms	Billed Duration: 288 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b18d2ce-3951412271bac4e23204ea80	SegmentId: eced319e082f4407	Sampled: true
- `13:49:20` 12-10 04:02 REPORT RequestId: b96b1a24-3866-454f-bb67-38a754a7ebe2	Duration: 1051.21 ms	Billed Duration: 1426 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	Init Duration: 374.42 ms	
XRAY TraceId: 1-6b1a244e-6490576d5516e74f7784bea8	SegmentId: 36d94423b673f872	Sampled: true
- `13:49:20` 12-10 04:03 REPORT RequestId: b96b1a24-3866-454f-bb67-38a754a7ebe2	Duration: 259.95 ms	Billed Duration: 260 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1a244e-6490576d5516e74f7784bea8	SegmentId: 935004461003b5a3	Sampled: true
- `13:49:20` 12-10 04:05 REPORT RequestId: b96b1a24-3866-454f-bb67-38a754a7ebe2	Duration: 315.69 ms	Billed Duration: 316 ms	Memory Size: 2048 MB	Max Memory Used: 128 MB	
XRAY TraceId: 1-6b1a244e-6490576d5516e74f7784bea8	SegmentId: bbc4b8382331b2f4	Sampled: true
- `13:49:20` 12-11 04:02 REPORT RequestId: b96b1b75-b866-454f-bb67-38a754a7ebe2	Duration: 846.92 ms	Billed Duration: 1225 ms	Memory Size: 2048 MB	Max Memory Used: 126 MB	Init Duration: 377.86 ms	
XRAY TraceId: 1-6b1b75ce-6c9083cd54fd4fcf4ea6a6e6	SegmentId: bca5a77a9dd8bb0a	Sampled: true
- `13:49:20` 12-11 04:03 REPORT RequestId: b96b1b75-b866-454f-bb67-38a754a7ebe2	Duration: 354.99 ms	Billed Duration: 355 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1b75ce-6c9083cd54fd4fcf4ea6a6e6	SegmentId: e5f9f6c614b94ad8	Sampled: true
- `13:49:20` 12-11 04:05 REPORT RequestId: b96b1b75-b866-454f-bb67-38a754a7ebe2	Duration: 245.59 ms	Billed Duration: 246 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1b75ce-6c9083cd54fd4fcf4ea6a6e6	SegmentId: e5bd08947cea62d6	Sampled: true
- `13:49:20` --- justhodl-stock-volatility
- `13:49:20` timeout=900 memory=2048 last_modified=2026-12-07T00:01:08.000+0000
- `13:49:23` 12-06 04:09 stock-volatility 2026-12-04: 4271 stocks, 3201 ETFs; median stock hv21 54.26%, median day spread 3.85%; 2776758 bytes, 146.9s, errors 0
- `13:49:23` 12-07 04:08 stock-volatility 2026-12-04: 4271 stocks, 3201 ETFs; median stock hv21 54.26%, median day spread 3.85%; 2776758 bytes, 133.6s, errors 0
- `13:49:23` 12-08 04:06 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-08 04:07 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-08 04:09 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-09 04:06 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-09 04:07 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-09 04:09 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-10 04:06 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-10 04:07 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-10 04:09 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-11 04:06 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-11 04:07 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-11 04:09 [ERROR] RuntimeError: SPY's last banked bar is 2026-12-11, the manifest says 2026-12-10: the bank is mid-fold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 711, in lambda_handler
    out = build(s3, now, remaining_s=remaining)
  File "/var/task/lambda_function.py", line 605, in build
    raise Ru
- `13:49:23` 12-09 04:07 REPORT RequestId: a36b18d3-a87d-449b-8205-ab432eab0324	Duration: 312.44 ms	Billed Duration: 313 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b18d3c8-1557f2a47146a59425e1a831	SegmentId: 5e03631e6100fc1c	Sampled: true
- `13:49:23` 12-09 04:09 REPORT RequestId: a36b18d3-a87d-449b-8205-ab432eab0324	Duration: 295.55 ms	Billed Duration: 296 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b18d3c8-1557f2a47146a59425e1a831	SegmentId: 3c8695b716357c0a	Sampled: true
- `13:49:23` 12-10 04:06 REPORT RequestId: a36b1a25-287d-449b-8205-ab432eab0324	Duration: 934.75 ms	Billed Duration: 1300 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	Init Duration: 364.57 ms	
XRAY TraceId: 1-6b1a2548-347cbf5d514a0a4438b802d3	SegmentId: 47580b615769d50c	Sampled: true
- `13:49:23` 12-10 04:07 REPORT RequestId: a36b1a25-287d-449b-8205-ab432eab0324	Duration: 314.85 ms	Billed Duration: 315 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1a2548-347cbf5d514a0a4438b802d3	SegmentId: 554280b8febd9696	Sampled: true
- `13:49:23` 12-10 04:09 REPORT RequestId: a36b1a25-287d-449b-8205-ab432eab0324	Duration: 285.93 ms	Billed Duration: 286 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1a2548-347cbf5d514a0a4438b802d3	SegmentId: 8c533050be8b18ea	Sampled: true
- `13:49:23` 12-11 04:06 REPORT RequestId: a36b1b76-a87d-449b-8205-ab432eab0324	Duration: 1028.65 ms	Billed Duration: 1334 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	Init Duration: 304.37 ms	
XRAY TraceId: 1-6b1b76c8-29f8fe191f5034b12d1fd399	SegmentId: d984ad4885a3bc03	Sampled: true
- `13:49:23` 12-11 04:07 REPORT RequestId: a36b1b76-a87d-449b-8205-ab432eab0324	Duration: 322.08 ms	Billed Duration: 323 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1b76c8-29f8fe191f5034b12d1fd399	SegmentId: ef61fe4d8e0ece05	Sampled: true
- `13:49:23` 12-11 04:09 REPORT RequestId: a36b1b76-a87d-449b-8205-ab432eab0324	Duration: 394.19 ms	Billed Duration: 395 ms	Memory Size: 2048 MB	Max Memory Used: 127 MB	
XRAY TraceId: 1-6b1b76c8-29f8fe191f5034b12d1fd399	SegmentId: ba98c7a4ebc3ee26	Sampled: true
- `13:49:23` --- justhodl-sector-rotation
- `13:49:23` timeout=300 memory=1024 last_modified=2026-12-06T23:56:38.000+0000
- `13:49:27` 12-08 18:38 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in r
- `13:49:27` 12-09 18:38 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in r
- `13:49:27` 12-10 13:31 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in r
- `13:49:27` 12-10 18:38 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in r
- `13:49:27` 12-11 13:31 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in r
- `13:49:27` 12-09 18:38 REPORT RequestId: d33d8d50-093f-48d0-9b08-61b0ab1e75d7	Duration: 5508.32 ms	Billed Duration: 5824 ms	Memory Size: 1024 MB	Max Memory Used: 251 MB	Init Duration: 315.25 ms	
XRAY TraceId: 1-6b19a018-364fdc17515d853904febca0	SegmentId: c9a2745dcbeac22c	Sampled: true
- `13:49:27` 12-09 18:39 REPORT RequestId: d33d8d50-093f-48d0-9b08-61b0ab1e75d7	Duration: 251.65 ms	Billed Duration: 252 ms	Memory Size: 1024 MB	Max Memory Used: 251 MB	
XRAY TraceId: 1-6b19a018-364fdc17515d853904febca0	SegmentId: a3d78da0e1b9111b	Sampled: true
- `13:49:27` 12-10 13:31 REPORT RequestId: f4eeb8c2-2008-45e6-ad00-a8c5e1dfdd39	Duration: 5281.91 ms	Billed Duration: 5612 ms	Memory Size: 1024 MB	Max Memory Used: 245 MB	Init Duration: 329.71 ms	
XRAY TraceId: 1-6b1aa97e-1c88a6cf32981d4f01fd242e	SegmentId: c90e4110429754f2	Sampled: true
- `13:49:27` 12-10 13:31 REPORT RequestId: f4eeb8c2-2008-45e6-ad00-a8c5e1dfdd39	Duration: 227.30 ms	Billed Duration: 228 ms	Memory Size: 1024 MB	Max Memory Used: 245 MB	
XRAY TraceId: 1-6b1aa97e-1c88a6cf32981d4f01fd242e	SegmentId: 645c80d7ef9186b8	Sampled: true
- `13:49:27` 12-10 18:38 REPORT RequestId: f133733c-8608-4494-9b73-66c8b2f5c728	Duration: 5922.14 ms	Billed Duration: 6436 ms	Memory Size: 1024 MB	Max Memory Used: 244 MB	Init Duration: 512.97 ms	
XRAY TraceId: 1-6b1af198-1253b56c77b89cb95be947aa	SegmentId: 597631bf9cf76b2f	Sampled: true
- `13:49:27` 12-10 18:39 REPORT RequestId: f133733c-8608-4494-9b73-66c8b2f5c728	Duration: 274.31 ms	Billed Duration: 275 ms	Memory Size: 1024 MB	Max Memory Used: 244 MB	
XRAY TraceId: 1-6b1af198-1253b56c77b89cb95be947aa	SegmentId: d0d4d57653f46875	Sampled: true
- `13:49:27` 12-11 13:31 REPORT RequestId: 9fc4fcd6-3f21-4b34-bf93-a66f6f06a143	Duration: 5334.32 ms	Billed Duration: 5649 ms	Memory Size: 1024 MB	Max Memory Used: 242 MB	Init Duration: 314.57 ms	
XRAY TraceId: 1-6b1bfafe-215f1c0778e0d4dd7655941b	SegmentId: 8700e84251ca7ccd	Sampled: true
- `13:49:27` 12-11 13:32 REPORT RequestId: 9fc4fcd6-3f21-4b34-bf93-a66f6f06a143	Duration: 243.29 ms	Billed Duration: 244 ms	Memory Size: 1024 MB	Max Memory Used: 242 MB	
XRAY TraceId: 1-6b1bfafe-215f1c0778e0d4dd7655941b	SegmentId: caab685efc32464a	Sampled: true
- `13:49:27` --- justhodl-polygon-full
- `13:49:28` timeout=780 memory=1024 last_modified=2026-11-03T06:00:28.000+0000
- `13:49:31` 12-06 02:29 REPORT RequestId: 326b14c8-6f4b-48f1-8e38-f472e689bb36	Duration: 1345.91 ms	Billed Duration: 1845 ms	Memory Size: 1024 MB	Max Memory Used: 95 MB	Init Duration: 498.67 ms	
XRAY TraceId: 1-6b14c8a1-038fa9bf1dda4e0e50dadde8	SegmentId: b8c8a9544a6c0e47	Sampled: true
- `13:49:31` 12-07 02:29 REPORT RequestId: 326b1619-ef4b-48f1-8e38-f472e689bb36	Duration: 1388.52 ms	Billed Duration: 1922 ms	Memory Size: 1024 MB	Max Memory Used: 95 MB	Init Duration: 533.36 ms	
XRAY TraceId: 1-6b161a21-0e8a85fd26b56ca5619f9eb2	SegmentId: 028302710ca71c4a	Sampled: true
- `13:49:31` 12-08 02:29 REPORT RequestId: 326b176b-6f4b-48f1-8e38-f472e689bb36	Duration: 2127.28 ms	Billed Duration: 2630 ms	Memory Size: 1024 MB	Max Memory Used: 103 MB	Init Duration: 501.83 ms	
XRAY TraceId: 1-6b176ba1-0836f45701cda47b3ccded42	SegmentId: 5adaa3afb437b357	Sampled: true
- `13:49:31` 12-09 02:29 REPORT RequestId: 326b18bc-ef4b-48f1-8e38-f472e689bb36	Duration: 2172.31 ms	Billed Duration: 2683 ms	Memory Size: 1024 MB	Max Memory Used: 104 MB	Init Duration: 509.95 ms	
XRAY TraceId: 1-6b18bd21-23125e9d09f9315e61eac238	SegmentId: 1d3bdb5f697c93f6	Sampled: true
- `13:49:31` 12-10 02:29 REPORT RequestId: 326b1a0e-6f4b-48f1-8e38-f472e689bb36	Duration: 2077.38 ms	Billed Duration: 2594 ms	Memory Size: 1024 MB	Max Memory Used: 103 MB	Init Duration: 515.80 ms	
XRAY TraceId: 1-6b1a0ea1-4e9145187a19a7a946da6cee	SegmentId: da35fcb427fc8649	Sampled: true
- `13:49:31` 12-11 02:29 REPORT RequestId: 326b1b5f-ef4b-48f1-8e38-f472e689bb36	Duration: 2163.13 ms	Billed Duration: 2600 ms	Memory Size: 1024 MB	Max Memory Used: 103 MB	Init Duration: 436.19 ms	
XRAY TraceId: 1-6b1b6021-41d1f5b43bbd0e4e7669cfc2	SegmentId: a930f855a77b08dc	Sampled: true
- `13:49:31` ✅ read-only diagnosis complete

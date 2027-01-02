# ops 7962 - signal-halflife 2.0.0 live run

**Status:** success  
**Duration:** 33.4s  
**Finished:** 2026-12-15T09:57:15+00:00  

## Data

| computed_at | doc_before | duration_ms | elapsed | func_error | last_modified | max_memory_mb | memory | modified | n_outcomes | sha | size | started | status | timeout | version | wall_s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  | 1024 | 2026-12-15T09:55:41.000+0000 |  | r9lpbUEwOCQvHUHt5qpLYmB+q4/e83RSHr5Z5Fc7+Yo= |  |  |  | 600 |  |  |
|  | 2026-12-07 06:00:34+00:00 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  |  |  | 2026-12-15T09:56:42.444414+00:00 | 200 |  |  | 32.8 |
|  |  | 32160.08 |  |  |  | 117 |  |  |  |  |  |  |  |  |  |  |
| 2026-12-15T09:56:43.071513+00:00 |  |  | 31.68 |  | 2026-12-15 09:57:15+00:00 |  |  |  | 361222 |  | 470869 |  |  |  | 2.0.0 |  |

## Log
## deployed code

- `09:56:42` ✅ deployed code is 2.0.0
## invoke

- `09:57:15` response: {"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"ok\": true, \"n_engines\": 545, \"n_outcomes\": 361222, \"scan_complete\": true, \"summary\": {\"n_engines\": 545, \"n_fresh\": 65, \"n_decaying_or_dead\": 26, \"n_strengthening\": 4, \"n_marginal\": 450}, \"elapsed\": 31.68}"}
- `09:57:15` [INFO]	2026-12-15T09:57:14.747Z	1ca58ec1-6030-4e8a-badd-7b71ceed9fc7	scanned 361222 outcomes ({'items_read': 361222, 'pages': 461, 'segments': 4, 'complete': True, 'groups': 1656})
- `09:57:15` [INFO]	2026-12-15T09:57:14.752Z	1ca58ec1-6030-4e8a-badd-7b71ceed9fc7	computed stats for 545 engines
- `09:57:15` [ERROR]	2026-12-15T09:57:15.227Z	1ca58ec1-6030-4e8a-badd-7b71ceed9fc7	telegram_fail: HTTP Error 401: Unauthorized
- `09:57:15` REPORT RequestId: 1ca58ec1-6030-4e8a-badd-7b71ceed9fc7	Duration: 32160.08 ms	Billed Duration: 32573 ms	Memory Size: 1024 MB	Max Memory Used: 117 MB	Init Duration: 412.24 ms
## document

- `09:57:15` scan {"items_read": 361222, "pages": 461, "segments": 4, "complete": true, "groups": 1656}
- `09:57:15` summary {"n_engines": 545, "n_fresh": 65, "n_decaying_or_dead": 26, "n_strengthening": 4, "n_marginal": 450}
- `09:57:15` strongest dealer_duration_twist edge=0.5 peak@21d half-life=None n=12
- `09:57:15` strongest momentum_top_pick edge=0.5 peak@7d half-life=None n=18
- `09:57:15` strongest crypto_options_rr edge=0.3889 peak@30d half-life=None n=139
- `09:57:15` strongest frontrun_sniffer_setup edge=0.3571 peak@28d half-life=42 n=619
- `09:57:15` strongest eng:user-watchlist edge=0.3333 peak@30d half-life=None n=54
- `09:57:15` horizons in curves: day_1, day_3, day_5, day_7, day_10, day_14, day_20, day_21, day_28, day_30, day_42, day_56, day_60, day_63, day_90, day_126, day_180
- `09:57:15` history last: [{"ts": "2026-12-07T06:00:07.007941+00:00", "n_engines": 424, "n_fresh": 71, "n_decaying": 61, "n_strengthening": 0}, {"ts": "2026-12-15T09:56:43.071513+00:00", "n_engines": 545, "n_fresh": 65, "n_decaying": 26, "n_strengthening": 4}]
- `09:57:15` ✅ document rewritten by 2.0.0 with a complete scan

# ops 18406 - KA metrics, symdir dead letters, BIS bank

**Status:** success  
**Duration:** 14.2s  
**Finished:** 2026-12-26T09:48:11+00:00  

## Data

| dlq_depth | error_lines | key | kinds | memory | modified | timeout | written |
|---|---|---|---|---|---|---|---|
|  |  |  |  |  | 2026-12-25T22:10:29.000+0000 | 600 |  |
|  |  |  |  | 6144 | 2026-12-25T23:32:38.000+0000 | 900 |  |
|  | 0 |  | 0 |  |  |  |  |
| 5653 |  |  |  |  |  |  |  |
|  |  | data/warm/bis/xru/latest-summary.json |  |  |  |  | 2026-12-22T21:37:19+00:00 |
|  |  | data/warm/bis/xru/monthly.json.gz |  |  |  |  | 2026-12-17T21:37:26+00:00 |
|  |  | data/warm/bis/xru/WS_XRU_M.csv.gz |  |  |  |  | 2026-12-17T21:37:25+00:00 |

## Log
## KA metrics since Dec 25 10:15 UTC

- `09:48:02` 12-22 13:51 REPORT 300s
- `09:48:02` 12-22 13:56 REPORT 219s
- `09:48:02` 12-22 18:51 REPORT 0s
- `09:48:02` 12-22 18:55 REPORT 0s
- `09:48:02` 12-23 13:48 REPORT 120s
- `09:48:02` 12-23 18:07 REPORT 0s
- `09:48:02` 12-23 18:09 REPORT 0s
- `09:48:02` 12-23 18:27 REPORT 0s
- `09:48:02` 12-23 19:36 REPORT 0s
- `09:48:02` 12-23 19:38 REPORT 0s
- `09:48:02` 12-23 19:40 REPORT 0s
- `09:48:02` 12-23 21:13 REPORT 0s
- `09:48:02` 12-23 23:21 REPORT 79s
- `09:48:02` 12-24 09:56 REPORT 0s
- `09:48:02` 12-24 09:59 REPORT 0s
- `09:48:02` 12-24 13:51 REPORT 300s
- `09:48:02` 12-24 13:57 REPORT 300s
- `09:48:02` 12-24 14:04 REPORT 300s
- `09:48:02` 12-25 01:27 REPORT 0s
- `09:48:02` 12-25 10:01 REPORT 232s
## symdir errors, last 30 hours

## BIS currency bank

- `09:48:10` 12-25 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 61, in lambda_handler |     text = ask() |   File "/var/task/lambda_function.py", line 44, in ask |     with urllib.reques
- `09:48:10` 12-25 21:37 REPORT RequestId: 276b2ee1-fcec-483b-85e3-53308fd4ce9b	Duration: 401.15 ms	Billed Duration: 900 ms	Memory Size: 512 MB	Max Memory Used: 93 MB	Init Duration: 498.03 ms	 | XRAY TraceId: 1-6b2ee208-0671833c41b78b6274a55ec8	SegmentId: af58bec4a5722bb5	Sampled: tru

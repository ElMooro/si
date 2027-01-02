# ops 7763 - fortress S&P 500 members read

**Status:** failure  
**Duration:** 235.4s  
**Finished:** 2026-12-14T00:45:13+00:00  

## Data

| board | board_sp500 | function_error | generated | inputs_sp500 | last_modified | ledger | ledger_sp500_tag | n_scored | seconds | sp500_as_of | sp500_members | sp500_members_type | tiers | version |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |  |  | 2026-12-11T22:03:45.385383+00:00 | 486 | dict |  |  |
| 800 | 0 |  | None |  | 2026-12-12 03:31:45+00:00 | 2175 | 0 |  |  |  |  |  |  | 2.2.2 |
|  |  | Unhandled |  |  |  |  |  |  | 3.7 |  |  |  |  |  |
| 800 | 0 |  | None | 2026-12-11T22:03:45.385383+00:00 | 2026-12-12 03:31:45+00:00 | 2175 | 0 | 5153 |  |  |  |  | {"FORTRESS_COIL": 17, "COILED": 98, "ACCUMULATING": 504, "WATCH": 1164, "SCREENED": 3370} | 2.2.2 |

## Log
## before (last published)

- `00:45:09` ✅ justhodl-fortress carries 2.2.3
## live run

- `00:45:12` [fortress]    2.9s v2 feeds: stock_exposure=0 dark=0 congress=40 options=0 insider_clusters=394 y10=None regime=UNAVAILABLE/CONCERNED backtest=2026-12-13T09:05:21+00:00
- `00:45:12` [ERROR] NameError: name 'spx' is not defined
- `00:45:12` Traceback (most recent call last):
- `00:45:12`   File "/var/task/lambda_function.py", line 3068, in lambda_handler
- `00:45:12`     F = load_feeds()
- `00:45:12`   File "/var/task/lambda_function.py", line 1219, in load_feeds
- `00:45:12`     len(res), len(F["f13"]), len(F["short"]), len(ib_), len(rev), len(spx)))
- `00:45:12` END RequestId: 67c13d37-d21c-4835-a9ca-191ff7d7eb0f
- `00:45:12` REPORT RequestId: 67c13d37-d21c-4835-a9ca-191ff7d7eb0f	Duration: 2947.77 ms	Billed Duration: 3414 ms	Memory Size: 8192 MB	Max Memory Used: 274 MB	Init Duration: 465.92 ms	
- `00:45:12` XRAY TraceId: 1-6b1f3c15-1338346e5eeedf5e2119b2f6	SegmentId: 5d6b077f58f6aa71	Sampled: true	
## after

- `00:45:13` ✗ fortress.json rewritten by this run
- `00:45:13` ✗ 0 of 800 board rows are S&P 500 members

# 7205 - the switch: warehouse first for the whole fleet, one engine excepted, 2026-12-04T01:00:46+00:00 (APPLY)

**Status:** success  
**Duration:** 1.0s  
**Finished:** 2026-12-04T01:00:47+00:00  

## Data

| excepted | set_at |
|---|---|
| 1 | 2026-12-04T01:00:46+00:00 |

## Log
## 1. before (dry-run view: nothing written yet)

- `01:00:46` ✅ the repo's stand-in is 1.7.0 and knows the mode
- `01:00:46` the switch before: massive=first | only 20 engine(s) | except None | set_by ops_7181_warehouse_first_switch_first_group at 2026-12-03T01:37:29+00:00
- `01:00:46` ✅ the switch is as ops 7181 left it (first, for the first group of 20)
- `01:00:46` the coin factor table: written 2026-12-04T00:21:58 (0.6 h ago), schema coin-volume-scale.v1, 305 coins, the market's factor 0.0322781, BTC 0.0387591, ETH 0.035929, first keys ['00USD', '1INCHUSD', 'AAVEUSD', 'ABTUSD']
- `01:00:46` ✅ the coin factor table is in the bucket, fresh, with factors for 305 coins including BTC and ETH
- `01:00:46` ✅ justhodl-daily-report-v3 carries code deployed 12-03 03:30 UTC (after the stand-in learned 'except')
- `01:00:46` ✅ justhodl-bottom carries code deployed 12-03 03:24 UTC (after the stand-in learned 'except')
- `01:00:46` ✅ justhodl-katlin carries code deployed 12-03 05:04 UTC (after the stand-in learned 'except')
- `01:00:46` under the new object the stand-in decides: {"justhodl-bottom": "first", "justhodl-katlin": "first", "justhodl-daily-report-v3": "auto", "justhodl-etf-flows": "first", "justhodl-market-internals": "first", "justhodl-leaders": "first", "justhodl-strength": "first", "justhodl-sector-rotation": "first", "justhodl-crypto-enricher": "first", "justhodl-options-gamma": "first"}
- `01:00:46` ✅ the excepted engine stays in auto, every other sampled engine is first
## 2. the write

- `01:00:47` ✅ the switch as written and read back: first for every engine, except daily-report-v3
- `01:00:47` ✅ every engine that carries the stand-in is on the warehouse first within five minutes of its next run

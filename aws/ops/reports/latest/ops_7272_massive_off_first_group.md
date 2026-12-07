# 7272 - the switch: Massive OFF for a first group of eight engines, 2026-12-07T00:20:24+00:00 (APPLY, once)

**Status:** success  
**Duration:** 1.4s  
**Finished:** 2026-12-07T00:20:26+00:00  

## Data

| failed_checks | off |
|---|---|
| 0 | 8 |

## Log
## 1. before (dry-run view: nothing written yet)

- `00:20:24` ✅ the repo's stand-in is 1.8.0 and knows the mode
- `00:20:24` the switch before: massive=first | only None | except ['justhodl-daily-report-v3'] | modes None | set_by ops_7205_warehouse_first_whole_fleet at 2026-12-04T01:00:46+00:00
- `00:20:24` ✅ the switch is as ops 7205 left it (first for the whole fleet, the daily report excepted, nobody off)
- `00:20:25` ✅ justhodl-breadth-thrust carries code deployed 12-06 23:14 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-ma200-reclaim carries code deployed 12-06 23:36 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-supply-chain-graph carries code deployed 12-07 00:02 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-crypto-ma200 carries code deployed 12-06 23:18 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-corporate-actions carries code deployed 12-06 23:16 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-deal-scanner carries code deployed 12-06 23:20 UTC (stand-in 1.8.0)
- `00:20:25` ✅ justhodl-factor-risk carries code deployed 12-06 23:24 UTC (stand-in 1.8.0)
- `00:20:26` ✅ justhodl-liquidity-profile carries code deployed 12-06 23:35 UTC (stand-in 1.8.0)
- `00:20:26` under the new object the stand-in decides: {"justhodl-breadth-thrust": "off", "justhodl-ma200-reclaim": "off", "justhodl-supply-chain-graph": "off", "justhodl-crypto-ma200": "off", "justhodl-corporate-actions": "off", "justhodl-deal-scanner": "off", "justhodl-factor-risk": "off", "justhodl-liquidity-profile": "off", "justhodl-risk-regime": "first", "justhodl-bottom": "first", "justhodl-katlin": "first", "justhodl-market-internals": "first", "justhodl-leaders": "first", "justhodl-etf-flows": "first", "justhodl-daily-report-v3": "auto"}
- `00:20:26` ✅ the eight are off, every other sampled engine stays first, the daily report stays in auto
## 2. the write

- `00:20:26` ✅ the switch object now reads back as written (971 bytes): 8 engines off
- `00:20:26` each engine reads the switch at most every five minutes; its next own run is the proof (ops 7139 section 3b, ops 7274)

# 7278 - the switch: Massive OFF for the whole fleet, two engines apart, 2026-12-07T22:40:24+00:00 (APPLY, once)

**Status:** success  
**Duration:** 3.5s  
**Finished:** 2026-12-07T22:40:28+00:00  

## Data

| failed_checks |
|---|
| 0 |

## Log
## 1. before (dry-run view: nothing written yet)

- `22:40:24` ✅ the repo's stand-in is 1.8.0 and knows the mode
- `22:40:25` the switch before: massive=first | except ['justhodl-daily-report-v3', 'justhodl-symdir'] | off: ['justhodl-breadth-thrust', 'justhodl-corporate-actions', 'justhodl-crypto-ma200', 'justhodl-deal-scanner', 'justhodl-factor-risk', 'justhodl-liquidity-profile', 'justhodl-ma200-reclaim', 'justhodl-supply-chain-graph'] | set_by ops_7272_massive_off_first_group at 2026-12-07T00:20:24+00:00
- `22:40:25` ✅ the switch is as ops 7272 left it (first for the fleet, the first group of eight off; the directory excepted or not yet)
- `22:40:25` ✅ the first group has had 22.3 hours with Massive off
- `22:40:28` ✅ 17 sampled engines carry code deployed after the stand-in learned what off must say; not: []
- `22:40:28` under the new object the stand-in decides: {"justhodl-breadth-thrust": "off", "justhodl-crypto-ma200": "off", "justhodl-corporate-actions": "off", "justhodl-bottom": "off", "justhodl-katlin": "off", "justhodl-market-internals": "off", "justhodl-leaders": "off", "justhodl-strength": "off", "justhodl-etf-flows": "off", "justhodl-sector-rotation": "off", "justhodl-tradingview": "off", "justhodl-options-gamma": "off", "justhodl-stock-analyzer": "off", "justhodl-portfolio-snapshot": "off", "justhodl-chart-data": "off", "justhodl-risk-regime": "first", "justhodl-daily-report-v3": "auto", "justhodl-symdir": "auto"}
- `22:40:28` ✅ every sampled engine is off, risk-regime stays first, the daily report and the directory stay in auto
## 2. the write

- `22:40:28` ✅ the switch object now reads back as written (1304 bytes): massive=off
- `22:40:28` each engine reads the switch at most every five minutes; its next own run is the proof (ops 7139 section 3b)

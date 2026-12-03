# 7139 - the fleet lane's importers running by themselves, 2026-12-03T14:19+00:00 (read-only)

**Status:** success  
**Duration:** 156.8s  
**Finished:** 2026-12-03T14:21:40+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|
| 0 | 0 | 120 | 120 | 0 | 54 | 2 | 8 | 6 |

## Log
## 1. the code they carry

- `14:20:05` ✅ 120 of 120 importers carry code changed after the push of 2026-12-03 03:10 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `14:21:37` 54 of 120 importers have run since the deploy
- `14:21:37` ✅ no failure names the shim or the stand-in: []
- `14:21:37` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `14:21:37` engines that failed the day before the deploy: 0; failing since: 0
## 3. where the stand-in spoke

- `14:21:37`    cftc-futures-positioning-agent: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `14:21:37`    justhodl-corporate-actions: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `14:21:37`    justhodl-etf-flows: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `14:21:37`    justhodl-market-internals: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `14:21:37`    justhodl-options-gamma: 1 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `14:21:37`    justhodl-price-redundancy: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `14:21:37`    justhodl-risk-regime: 2 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `14:21:37`    justhodl-upside-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `14:21:37` 8 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `14:21:39` answered from the warehouse first (6): corporate-actions, etf-flows, market-internals, price-redundancy, risk-regime, upside-radar
- `14:21:39` answered from the warehouse after a refusal from Massive (3): cftc-futures-positioning-agent, options-gamma, price-redundancy
- `14:21:39`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- corporate-actions
- `14:21:39`    still Massive's: /v3/snapshot/options/<name>  <- risk-regime
- `14:21:39` 2 kinds of request were sent on to Massive by engines on the warehouse first
## 4. the switch

- `14:21:40` the switch object says: b'{\n "massive": "first",\n "only": [\n  "justhodl-corporate-actions",\n  "justhodl-crypto-ma200",\n  "justhodl-etf-flows",\n  "'
- `14:21:40` ✅ read

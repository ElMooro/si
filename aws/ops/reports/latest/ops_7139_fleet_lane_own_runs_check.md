# 7139 - the fleet lane's importers running by themselves, 2026-12-04T01:21+00:00 (read-only)

**Status:** success  
**Duration:** 192.1s  
**Finished:** 2026-12-04T01:24:48+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|
| 0 | 1 | 120 | 120 | 1 | 107 | 4 | 15 | 12 |

## Log
## 1. the code they carry

- `01:22:23` ✅ 120 of 120 importers carry code changed after the push of 2026-12-03 03:10 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `01:24:44` 107 of 120 importers have run since the deploy
- `01:24:44`    justhodl-sector-tilt: 1 failure line(s) in 2 run(s) - [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 30, in lambda_handler
    resul
- `01:24:44` ✅ no failure names the shim or the stand-in: []
- `01:24:44` engines failing now that did not fail the day before: ['justhodl-sector-tilt'] (read each: a failure of its own, or ours?)
- `01:24:44` engines that failed the day before the deploy: 0; failing since: 1
## 3. where the stand-in spoke

- `01:24:44`    cftc-futures-positioning-agent: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `01:24:44`    justhodl-asset-compass: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-breadth-thrust: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - Massive asked
- `01:24:44`    justhodl-corporate-actions: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `01:24:44`    justhodl-crypto-ma200: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-deal-scanner: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `01:24:44`    justhodl-etf-flows: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-ma200-reclaim: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-market-internals: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-options-gamma: 5 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `01:24:44`    justhodl-price-redundancy: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `01:24:44`    justhodl-risk-regime: 12 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `01:24:44`    justhodl-spx-ma: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44`    justhodl-supply-chain-graph: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - Massive asked
- `01:24:44`    justhodl-upside-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `01:24:44` 15 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `01:24:48` answered from the warehouse first (12): asset-compass, corporate-actions, crypto-ma200, deal-scanner, etf-flows, ma200-reclaim, market-internals, price-redundancy, risk-regime, spx-ma, supply-chain-graph, upside-radar
- `01:24:48` answered from the warehouse after a refusal from Massive (3): cftc-futures-positioning-agent, options-gamma, price-redundancy
- `01:24:48`    still Massive's: /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `01:24:48`    still Massive's: /v2/aggs/grouped/locale/us/market/stocks/<day>  <- breadth-thrust, ma200-reclaim, supply-chain-graph
- `01:24:48`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- corporate-actions, deal-scanner
- `01:24:48`    still Massive's: /v3/snapshot/options/<name>  <- risk-regime
- `01:24:48` 4 kinds of request were sent on to Massive by engines on the warehouse first
## 4. the switch

- `01:24:48` the switch object says: b'{\n "massive": "first",\n "except": [\n  "justhodl-daily-report-v3"\n ],\n "set_at": "2026-12-04T01:00:46+00:00",\n "set_by": '
- `01:24:48` ✅ read

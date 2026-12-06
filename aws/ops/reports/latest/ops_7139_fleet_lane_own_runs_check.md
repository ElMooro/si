# 7139 - the fleet lane's importers running by themselves, 2026-12-06T21:05+00:00 (read-only)

**Status:** success  
**Duration:** 205.5s  
**Finished:** 2026-12-06T21:09:00+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|
| 0 | 1 | 120 | 120 | 1 | 113 | 4 | 20 | 17 |

## Log
## 1. the code they carry

- `21:06:20` ✅ 120 of 120 importers carry code changed after the push of 2026-12-03 03:10 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `21:08:55` 113 of 120 importers have run since the deploy
- `21:08:55`    justhodl-sector-tilt: 1 failure line(s) in 2 run(s) - [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 30, in lambda_handler
    resul
- `21:08:55` ✅ no failure names the shim or the stand-in: []
- `21:08:55` engines failing now that did not fail the day before: ['justhodl-sector-tilt'] (read each: a failure of its own, or ours?)
- `21:08:55` engines that failed the day before the deploy: 0; failing since: 1
## 3. where the stand-in spoke

- `21:08:55`    cftc-futures-positioning-agent: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `21:08:55`    justhodl-asset-compass: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-breadth-thrust: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - Massive asked
- `21:08:55`    justhodl-corporate-actions: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `21:08:55`    justhodl-crypto-ma200: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-deal-scanner: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `21:08:55`    justhodl-etf-flows: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-factor-risk: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `21:08:55`    justhodl-gap-metrics: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-liquidity-profile: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `21:08:55`    justhodl-ma200-reclaim: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-market-internals: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-options-gamma: 5 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `21:08:55`    justhodl-pnl-attribution: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-price-redundancy: 2 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `21:08:55`    justhodl-risk-regime: 12 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `21:08:55`    justhodl-spx-beaters: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-spx-ma: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55`    justhodl-supply-chain-graph: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - Massive asked
- `21:08:55`    justhodl-upside-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `21:08:55` 20 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `21:09:00` answered from the warehouse first (17): asset-compass, corporate-actions, crypto-ma200, deal-scanner, etf-flows, factor-risk, gap-metrics, liquidity-profile, ma200-reclaim, market-internals, pnl-attribution, price-redundancy, risk-regime, spx-beaters, spx-ma, supply-chain-graph, upside-radar
- `21:09:00` answered from the warehouse after a refusal from Massive (3): cftc-futures-positioning-agent, options-gamma, price-redundancy
- `21:09:00`    still Massive's: /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `21:09:00`    still Massive's: /v2/aggs/grouped/locale/us/market/stocks/<day>  <- breadth-thrust, ma200-reclaim, supply-chain-graph
- `21:09:00`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- corporate-actions, deal-scanner, factor-risk, liquidity-profile
- `21:09:00`    still Massive's: /v3/snapshot/options/<name>  <- risk-regime
- `21:09:00` 4 kinds of request were sent on to Massive by engines on the warehouse first
## 4. the switch

- `21:09:00` the switch object says: b'{\n "massive": "first",\n "except": [\n  "justhodl-daily-report-v3"\n ],\n "set_at": "2026-12-04T01:00:46+00:00",\n "set_by": '
- `21:09:00` ✅ read

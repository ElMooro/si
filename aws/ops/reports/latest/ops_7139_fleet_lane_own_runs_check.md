# 7139 - the fleet lane's importers running by themselves, 2026-12-07T15:21+00:00 (read-only)

**Status:** success  
**Duration:** 185.1s  
**Finished:** 2026-12-07T15:24:36+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | ran_off | refused_kinds_off | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1 | 120 | 120 | 0 | 76 | 2 | 1 | 5 | 44 | 35 |

## Log
## 1. the code they carry

- `15:22:28` ✅ 120 of 120 importers carry code changed after the push of 2026-12-06 22:59 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `15:24:24` 76 of 120 importers have run since the deploy
- `15:24:24`    justhodl-cycle-clock: 1 failure line(s) in 2 run(s) (it failed the day before the deploy too) - [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 29, in lambda_handler
    result
- `15:24:24` ✅ no failure names the shim or the stand-in: []
- `15:24:24` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `15:24:24` engines that failed the day before the deploy: 1; failing since: 1
## 3. where the stand-in spoke

- `15:24:24`    cftc-futures-positioning-agent: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/prev - Massive asked
- `15:24:24`    justhodl-alert-backtester: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-anomaly-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-corporate-actions: 1 line(s) - [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `15:24:24`    justhodl-correlation-surface: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-crisis-canaries: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-crypto-emergence: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-crypto-ma200: 2 line(s) - [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/global/market/crypto/<day> - refused here
- `15:24:24`    justhodl-cyclical-bagger: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-dislocation-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-earnings-tracker: 3 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-edge-engine: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-etf-flows: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-fiat-peg-monitor: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-gap-metrics: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-impact-graph: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-industry-rotation: 8 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-insider-radar: 3 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-intraday-pulse: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-leadlag-graph: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-ma-reversion: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-market-map: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-miss-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-momentum-scanner: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-narrative-density-tracker: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-opex-calendar: 2 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `15:24:24`    justhodl-options-analytics: 2 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `15:24:24`    justhodl-options-gamma: 2 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `15:24:24`    justhodl-pairs-scanner: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-phase-detector: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-polygon-fx-regime: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-price-redundancy: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-regime-conditional-trust: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-risk-regime: 4 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `15:24:24`    justhodl-rotation-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-seasonality: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-signal-harvester: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/prev - Massive asked
- `15:24:24`    justhodl-sizing-engine: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-stress-loadings: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-tail-risk: 1 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `15:24:24`    justhodl-theme-detector: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24`    justhodl-theme-rotation: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-tv-watchlist-tracker: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `15:24:24`    justhodl-upside-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:24:24` 44 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `15:24:36` answered from the warehouse first (35): cftc-futures-positioning-agent, alert-backtester, anomaly-detector, correlation-surface, crisis-canaries, crypto-emergence, cyclical-bagger, dislocation-detector, earnings-tracker, edge-engine, etf-flows, fiat-peg-monitor, gap-metrics, impact-graph, insider-radar, intraday-pulse, ma-reversion, market-map, miss-detector, momentum-scanner, narrative-density-tracker, options-analytics, options-gamma, pairs-scanner, phase-detector, polygon-fx-regime, price-redundancy, regime-conditional-trust, risk-regime, rotation-radar, seasonality, sizing-engine, stress-loadings, theme-detector, upside-radar
- `15:24:36` answered from the warehouse after a refusal from Massive (1): price-redundancy
- `15:24:36`    still Massive's: /benzinga/v1/earnings  <- earnings-tracker
- `15:24:36`    still Massive's: /v2/aggs/grouped/locale/us/market/stocks/<day>  <- phase-detector
- `15:24:36`    still Massive's: /v2/aggs/ticker/<name>/prev  <- cftc-futures-positioning-agent, signal-harvester
- `15:24:36`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- cyclical-bagger, earnings-tracker, industry-rotation, insider-radar, leadlag-graph, sizing-engine, theme-detector, theme-rotation, tv-watchlist-tracker
- `15:24:36`    still Massive's: /v3/snapshot/options/<name>  <- opex-calendar, options-analytics, options-gamma, risk-regime, tail-risk
- `15:24:36` 5 kinds of request were sent on to Massive by engines on the warehouse first
- `15:24:36` ran with Massive OFF (2): corporate-actions, crypto-ma200
- `15:24:36`    refused with Massive off (the warehouse does not hold it): /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `15:24:36` ran with Massive off and were refused nothing (1): corporate-actions
## 4. the switch

- `15:24:36` the switch object says: b'{\n "massive": "first",\n "except": [\n  "justhodl-daily-report-v3",\n  "justhodl-symdir"\n ],\n "modes": {\n  "justhodl-breadth-thrust": "off",\n  "justhodl-ma200-reclaim": "off",\n  "justhodl-supply-chain-graph": "off",\n  "justhodl-crypto-ma200": "off",\n  "justhodl-corporate-actions": "off",\n  "justhodl-deal-scanner": "off",\n  "justhodl-factor-risk": "off",\n  "justhodl-liquidity-profile": "off"\n },\n "set_at": "2026-12-07T00:20:24+00:00",\n "set_by": "ops_7272_massive_off_first_group",\n "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; the engines named in modes run with Massive OFF (the warehouse alone; what it does not hold is refused in the engine and logged once); the engine named in except stays in auto (Massive first, the warehouse on a refusal)",\n "whole_fleet_first_since": "2026-12-04T01:00:46+00:00",'
- `15:24:36` ✅ read

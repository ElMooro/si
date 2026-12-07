# 7139 - the fleet lane's importers running by themselves, 2026-12-07T22:33+00:00 (read-only)

**Status:** success  
**Duration:** 230.2s  
**Finished:** 2026-12-07T22:37:44+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | ran_off | refused_kinds_off | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1 | 120 | 120 | 0 | 104 | 6 | 2 | 6 | 64 | 50 |

## Log
## 1. the code they carry

- `22:34:55` ✅ 120 of 120 importers carry code changed after the push of 2026-12-06 22:59 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `22:37:28` 104 of 120 importers have run since the deploy
- `22:37:28`    justhodl-cycle-clock: 1 failure line(s) in 2 run(s) (it failed the day before the deploy too) - [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 29, in lambda_handler
    result
- `22:37:28` ✅ no failure names the shim or the stand-in: []
- `22:37:28` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `22:37:28` engines that failed the day before the deploy: 1; failing since: 1
## 3. where the stand-in spoke

- `22:37:28`    cftc-futures-positioning-agent: 6 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/prev - Massive asked
- `22:37:28`    justhodl-alert-backtester: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-anomaly-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-bloomberg-v8: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-breadth-thrust: 1 line(s) - [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `22:37:28`    justhodl-chart-data: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-corporate-actions: 1 line(s) - [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `22:37:28`    justhodl-correlation-surface: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-crisis-canaries: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-crypto-emergence: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-crypto-etf-flows: 2 line(s) - [massive-standin] warehouse first: nothing held for /etf-global/v1/fund-flows - Massive asked
- `22:37:28`    justhodl-crypto-ma200: 2 line(s) - [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/global/market/crypto/<day> - refused here
- `22:37:28`    justhodl-cyclical-bagger: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-deal-scanner: 2 line(s) - [massive-standin] Massive is off: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - refused here
- `22:37:28`    justhodl-dislocation-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-earnings-tracker: 3 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-edge-engine: 4 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-etf-flows: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-factor-regime: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-fiat-peg-monitor: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-floor-audit: 3 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-gap-metrics: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-impact-graph: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-industry-rotation: 8 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-insider-radar: 3 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-intraday-pulse: 3 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-leadlag-graph: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-ma-reversion: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-ma200-reclaim: 1 line(s) - [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `22:37:28`    justhodl-macro-regime: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-market-map: 4 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-miss-detector: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-momentum-scanner: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-narrative-density-tracker: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-opex-calendar: 4 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-options-analytics: 11 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-options-gamma: 8 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-pairs-scanner: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-paper-book: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-phase-detector: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-polygon-fx-regime: 5 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-polygon-options-flow: 1 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-price-redundancy: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-readthrough: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-regime-conditional-trust: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-risk-ratios: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-risk-regime: 12 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-rotation-dashboard: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-rotation-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-seasonality: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-sector-emergence: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-signal-harvester: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/prev - Massive asked
- `22:37:28`    justhodl-signal-portfolio: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-sizing-engine: 2 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-spx-ma: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-stress-loadings: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-supply-chain-graph: 1 line(s) - [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `22:37:28`    justhodl-tail-risk: 6 line(s) - [massive-standin] warehouse first: nothing held for /v3/snapshot/options/<name> - Massive asked
- `22:37:28`    justhodl-technical-overlays: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-theme-detector: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-theme-rotation: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-tv-watchlist-tracker: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - Massive asked
- `22:37:28`    justhodl-upside-radar: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28`    justhodl-vol-regime: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `22:37:28` 64 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `22:37:44` answered from the warehouse first (50): cftc-futures-positioning-agent, alert-backtester, anomaly-detector, bloomberg-v8, chart-data, correlation-surface, crisis-canaries, crypto-emergence, crypto-etf-flows, cyclical-bagger, dislocation-detector, earnings-tracker, edge-engine, etf-flows, factor-regime, fiat-peg-monitor, floor-audit, gap-metrics, impact-graph, insider-radar, intraday-pulse, ma-reversion, macro-regime, market-map, miss-detector, momentum-scanner, narrative-density-tracker, options-analytics, options-gamma, pairs-scanner, paper-book, phase-detector, polygon-fx-regime, price-redundancy, readthrough, regime-conditional-trust, risk-ratios, risk-regime, rotation-dashboard, rotation-radar, seasonality, sector-emergence, signal-portfolio, sizing-engine, spx-ma, stress-loadings, technical-overlays, theme-detector, upside-radar, vol-regime
- `22:37:44` answered from the warehouse after a refusal from Massive (1): price-redundancy
- `22:37:44`    still Massive's: /benzinga/v1/earnings  <- earnings-tracker
- `22:37:44`    still Massive's: /etf-global/v1/fund-flows  <- crypto-etf-flows
- `22:37:44`    still Massive's: /v2/aggs/grouped/locale/us/market/stocks/<day>  <- floor-audit, phase-detector
- `22:37:44`    still Massive's: /v2/aggs/ticker/<name>/prev  <- cftc-futures-positioning-agent, signal-harvester
- `22:37:44`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- cyclical-bagger, earnings-tracker, floor-audit, industry-rotation, insider-radar, leadlag-graph, options-analytics, sizing-engine, theme-detector, theme-rotation, tv-watchlist-tracker
- `22:37:44`    still Massive's: /v3/snapshot/options/<name>  <- opex-calendar, options-analytics, options-gamma, polygon-options-flow, risk-regime, tail-risk
- `22:37:44` 6 kinds of request were sent on to Massive by engines on the warehouse first
- `22:37:44` ran with Massive OFF (6): breadth-thrust, corporate-actions, crypto-ma200, deal-scanner, ma200-reclaim, supply-chain-graph
- `22:37:44`    refused with Massive off (the warehouse does not hold it): /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `22:37:44`    refused with Massive off (the warehouse does not hold it): /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- deal-scanner
- `22:37:44` ran with Massive off and were refused nothing (4): breadth-thrust, corporate-actions, ma200-reclaim, supply-chain-graph
## 4. the switch

- `22:37:44` the switch object says: b'{\n "massive": "first",\n "except": [\n  "justhodl-daily-report-v3",\n  "justhodl-symdir"\n ],\n "modes": {\n  "justhodl-breadth-thrust": "off",\n  "justhodl-ma200-reclaim": "off",\n  "justhodl-supply-chain-graph": "off",\n  "justhodl-crypto-ma200": "off",\n  "justhodl-corporate-actions": "off",\n  "justhodl-deal-scanner": "off",\n  "justhodl-factor-risk": "off",\n  "justhodl-liquidity-profile": "off"\n },\n "set_at": "2026-12-07T00:20:24+00:00",\n "set_by": "ops_7272_massive_off_first_group",\n "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; the engines named in modes run with Massive OFF (the warehouse alone; what it does not hold is refused in the engine and logged once); the engine named in except stays in auto (Massive first, the warehouse on a refusal)",\n "whole_fleet_first_since": "2026-12-04T01:00:46+00:00",'
- `22:37:44` ✅ read

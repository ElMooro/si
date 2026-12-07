# 7274 - the engines running with Massive off (read only), 2026-12-07 00:48 UTC

**Status:** success  
**Duration:** 4.1s  
**Finished:** 2026-12-07T00:49:03+00:00  

## Data

| changed_shape | off | ran_off | refused_kinds | waiting |
|---|---|---|---|---|
| 0 | 8 | 1 | 1 | 7 |

## Log
- `00:49:00` the switch: massive=first, 8 engine(s) off, set 12-07 00:20 UTC by ops_7272_massive_off_first_group (0.5 h ago)
## breadth-thrust

- `00:49:00`    has not run since the switch
## corporate-actions

- `00:49:00`    has not run since the switch
## crypto-ma200

- `00:49:03`    1 run(s) since the switch, 0 failure line(s); seconds [0.7]; first 12-07 00:45 UTC, last 12-07 00:45 UTC
- `00:49:03`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): ['/v2/aggs/grouped/locale/global/market/crypto/<day>']
- `00:49:03`    the engine's own lines naming an HTTP status: {'403': 3, '404': 0, '429': 0}
- `00:49:03`    same shape     data/crypto-ma200.json: before 12-06 00:45 (2442 bytes, 96 values, 0 empty) | after 12-07 00:45 (2442 bytes, 96 values, 0 empty)
- `00:49:03`         its tables now: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1'] | before: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1']
- `00:49:03`         its own top-level figures, before -> after: {"engine": ["crypto-ma200", "crypto-ma200"], "version": ["1.0.0", "1.0.0"], "buffer_sessions": [235, 235], "universe": [49, 49], "fetched_this_run": [4, 4], "thesis": ["Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment.", "Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment."], "signals_logged": [0, 0]}
## deal-scanner

- `00:49:03`    has not run since the switch
## factor-risk

- `00:49:03`    has not run since the switch
## liquidity-profile

- `00:49:03`    has not run since the switch
## ma200-reclaim

- `00:49:03`    has not run since the switch
## supply-chain-graph

- `00:49:03`    has not run since the switch
## together

- `00:49:03` ran with Massive off: ['crypto-ma200']; not run yet: ['breadth-thrust', 'corporate-actions', 'deal-scanner', 'factor-risk', 'liquidity-profile', 'ma200-reclaim', 'supply-chain-graph']
- `00:49:03`    refused (the warehouse does not hold it): /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `00:49:03` ✅ no document changed shape

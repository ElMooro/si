# 7274 - the engines running with Massive off (read only), 2026-12-07 15:20 UTC

**Status:** success  
**Duration:** 6.6s  
**Finished:** 2026-12-07T15:20:10+00:00  

## Data

| changed_shape | off | ran_off | refused_kinds | waiting |
|---|---|---|---|---|
| 0 | 8 | 2 | 1 | 5 |

## Log
- `15:20:04` the switch: massive=first, 8 engine(s) off, set 12-07 00:20 UTC by ops_7272_massive_off_first_group (15.0 h ago)
## breadth-thrust

- `15:20:04`    has not run since the switch
## corporate-actions

- `15:20:06`    1 run(s) since the switch, 0 failure line(s); seconds [835.8]; first 12-07 06:44 UTC, last 12-07 06:44 UTC
- `15:20:06`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): nothing
- `15:20:06`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `15:20:06`    same shape     data/corporate-actions-index.json: before 12-06 06:44 (1124461 bytes, 45092 values, 3632 empty) | after 12-07 06:44 (1125510 bytes, 45108 values, 3584 empty)
- `15:20:06`         its tables now: ['tickers{} 5638'] | before: ['tickers{} 5636']
- `15:20:06`         its own top-level figures, before -> after: {"schema_version": ["1.0", "1.0"], "universe": [11799, 11789], "covered": [5636, 5638]}
## crypto-ma200

- `15:20:08`    1 run(s) since the switch, 0 failure line(s); seconds [0.7]; first 12-07 00:45 UTC, last 12-07 00:45 UTC
- `15:20:08`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): ['/v2/aggs/grouped/locale/global/market/crypto/<day>']
- `15:20:08`    the engine's own lines naming an HTTP status: {'403': 3, '404': 0, '429': 0}
- `15:20:08`    same shape     data/crypto-ma200.json: before 12-06 00:45 (2442 bytes, 96 values, 0 empty) | after 12-07 00:45 (2442 bytes, 96 values, 0 empty)
- `15:20:08`         its tables now: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1'] | before: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1']
- `15:20:08`         its own top-level figures, before -> after: {"engine": ["crypto-ma200", "crypto-ma200"], "version": ["1.0.0", "1.0.0"], "buffer_sessions": [235, 235], "universe": [49, 49], "fetched_this_run": [4, 4], "thesis": ["Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment.", "Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment."], "signals_logged": [0, 0]}
## deal-scanner

- `15:20:08`    has not run since the switch
## factor-risk

- `15:20:09`    1 run(s) since the switch, 0 failure line(s); seconds [2.9]; first 12-07 02:30 UTC, last 12-07 02:30 UTC
- `15:20:09`    the stand-in: NO off line (0 stand-in lines) - the run may have started before the switch was read; refused (the warehouse does not hold it): nothing
- `15:20:09`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `15:20:10`    same shape     data/factor-risk.json: before 12-06 02:30 (409900 bytes, 12958 values, 440 empty) | after 12-07 02:30 (411276 bytes, 12994 values, 440 empty)
- `15:20:10`         its tables now: ['proposed_book_model.loadings{} 944', 'risk_contributors 222', 'top_risk_contributors 15', 'scenarios 7'] | before: ['proposed_book_model.loadings{} 940', 'risk_contributors 224', 'top_risk_contributors 15', 'scenarios 7']
## liquidity-profile

- `15:20:10`    has not run since the switch
## ma200-reclaim

- `15:20:10`    has not run since the switch
## supply-chain-graph

- `15:20:10`    has not run since the switch
## together

- `15:20:10` ran with Massive off: ['corporate-actions', 'crypto-ma200']; not run yet: ['breadth-thrust', 'deal-scanner', 'liquidity-profile', 'ma200-reclaim', 'supply-chain-graph']
- `15:20:10`    refused (the warehouse does not hold it): /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `15:20:10` ✅ no document changed shape

# ops 18501 - STALE (30-54 h) declared outputs on 2026-12-25, their owners' processor and errors since 26 h (read-only)

**Status:** success  
**Duration:** 3.9s  
**Finished:** 2026-12-25T11:24:10+00:00  

## Data

| arm64_erred | erred_list | owner_engines | owners_arm64_dec24 | owners_not_invoked | owners_with_errors | stale_outputs |
|---|---|---|---|---|---|---|
| fifx-vol-migration,ka-metrics | boom-stage,fifx-vol-migration,ka-metrics | 41 | 8 | 20 | 3 | 54 |

## Log
- `11:24:08` 1798 declared outputs; 54 STALE (30-54 h) now (ops 18500 at 11:20 read 116; ops 17109 on Dec 24 read 71)
- `11:24:08` 41 owner engines
## A. owners: processor, last modified, errors / invocations last 26 h

- `11:24:10` owners by processor: {'x86_64': 33, 'arm64': 8} | arm64 and modified since Dec 24: 8 | with Errors > 0 in 26 h: 3 | with 0 invocations in 26 h: 20
- `11:24:10`   boom-stage [ERRORS]: x86_64 modified 2026-12-25T02:06 Active/Successful | errors 3 inv 3 | 1 stale output(s) 32-32 h: data/boom-stage.json
- `11:24:10`   fifx-vol-migration [ERRORS] [arm64 Dec 24]: arm64 modified 2026-12-24T15:09 Active/Successful | errors 3 inv 3 | 2 stale output(s) 32-32 h: data/fifx-vol-history.json, data/fifx-vol.json
- `11:24:10`   ka-metrics [ERRORS] [arm64 Dec 24]: arm64 modified 2026-12-25T10:15 Active/Successful | errors 3 inv 7 | 1 stale output(s) 36-36 h: data/ka-config.json
- `11:24:10`   accum-composite [NOT INVOKED]: x86_64 modified 2026-12-24T00:29 Active/Successful | errors 0 inv 0 | 1 stale output(s) 34-34 h: data/accum-composite.json
- `11:24:10`   alpha-calibrator [NOT INVOKED]: x86_64 modified 2026-12-24T10:12 Active/Successful | errors 0 inv 0 | 2 stale output(s) 35-35 h: data/calibration-history.json, data/calibration-latest.json
- `11:24:10`   altseason: x86_64 modified 2026-12-23T23:36 Active/Successful | errors 0 inv 1 | 1 stale output(s) 35-35 h: data/_altseason/global-history.json
- `11:24:10`   bagger-engine [NOT INVOKED]: x86_64 modified 2026-12-23T23:39 Active/Successful | errors 0 inv 0 | 1 stale output(s) 35-35 h: data/bagger-engine.json
- `11:24:10`   bis-gleif: x86_64 modified 2026-09-18T20:50 Active/Successful | errors 0 inv 1 | 1 stale output(s) 51-51 h: data/warm/bis/catalog.json.gz
- `11:24:10`   bloomberg-v8 [NOT INVOKED] [arm64 Dec 24]: arm64 modified 2026-12-24T10:15 Active/Successful | errors 0 inv 0 | 1 stale output(s) 42-42 h: data/bloomberg-report.json
- `11:24:10`   brain-compiler [NOT INVOKED]: x86_64 modified 2026-12-24T00:33 Active/Successful | errors 0 inv 0 | 1 stale output(s) 34-34 h: data/brain-compiler.json
- `11:24:10`   census-us [arm64 Dec 24]: arm64 modified 2026-12-24T15:09 Active/Successful | errors 0 inv 14 | 1 stale output(s) 52-52 h: data/warm/census-us/catalog.json.gz
- `11:24:10`   cftc-full-datasets: x86_64 modified 2026-11-29T01:19 Active/Successful | errors 0 inv 1 | 1 stale output(s) 38-38 h: data/warm/cftc/history/markets.json
- `11:24:10`   chart-vision [NOT INVOKED]: x86_64 modified 2026-12-07T21:12 Active/Successful | errors 0 inv 0 | 1 stale output(s) 43-43 h: data/chart-vision.json
- `11:24:10`   compound-aggregator: x86_64 modified 2026-10-02T10:53 Active/Successful | errors 0 inv 1 | 1 stale output(s) 38-38 h: data/compound-history.json
- `11:24:10`   crypto-emergence: x86_64 modified 2026-12-24T10:20 Active/Successful | errors 0 inv 1 | 1 stale output(s) 35-35 h: data/crypto-emergence.json
- `11:24:10`   distribution-composite [NOT INVOKED]: x86_64 modified 2026-12-24T00:37 Active/Successful | errors 0 inv 0 | 1 stale output(s) 34-34 h: data/distribution-composite.json
- `11:24:10`   fi-census [NOT INVOKED]: x86_64 modified 2026-12-25T03:24 Active/Successful | errors 0 inv 0 | 2 stale output(s) 34-34 h: data/fi-census.json, data/fi-census-matrix.json
- `11:24:10`   finra-agg [arm64 Dec 24]: arm64 modified 2026-12-24T15:09 Active/Successful | errors 0 inv 1 | 2 stale output(s) 46-46 h: data/finra-agg.json, data/finra-agg/series.json.gz
- `11:24:10`   forced-selling-bounce [NOT INVOKED]: x86_64 modified 2026-09-20T18:39 Active/Successful | errors 0 inv 0 | 1 stale output(s) 35-35 h: data/forced-selling-bounce.json
- `11:24:10`   fundamental-census [NOT INVOKED]: x86_64 modified 2026-12-23T23:54 Active/Successful | errors 0 inv 0 | 3 stale output(s) 35-35 h: data/fundamental-census-history.json, data/fundamental-census-matrix.json, data/fundamental-census.json
- `11:24:10`   gdelt-sentiment: x86_64 modified 2026-12-24T02:08 Active/Successful | errors 0 inv 1 | 1 stale output(s) 32-32 h: data/gdelt-news.json
- `11:24:10`   global-flows: x86_64 modified 2026-12-24T00:42 Active/Successful | errors 0 inv 2 | 1 stale output(s) 34-34 h: data/providers/mof/weekly-securities.json
- `11:24:10`   history-snapshotter: x86_64 modified 2026-12-24T02:10 Active/Successful | errors 0 inv 1 | 1 stale output(s) 32-32 h: data/history-index.json
- `11:24:10`   institutions [arm64 Dec 24]: arm64 modified 2026-12-24T15:09 Active/Successful | errors 0 inv 1 | 1 stale output(s) 33-33 h: data/institutions/followed/stocks.json
- `11:24:10`   inventory-drawdown [NOT INVOKED]: x86_64 modified 2026-12-25T03:40 Active/Successful | errors 0 inv 0 | 1 stale output(s) 36-36 h: data/inventory-drawdown.json
- `11:24:10`   market-map: x86_64 modified 2026-12-24T10:43 Active/Successful | errors 0 inv 97 | 1 stale output(s) 35-35 h: data/money-flow-map.json
- `11:24:10`   miss-detector: x86_64 modified 2026-12-24T10:44 Active/Successful | errors 0 inv 1 | 1 stale output(s) 34-34 h: data/miss-summary.json
- `11:24:10`   nyfed-dealer-survey [NOT INVOKED]: x86_64 modified 2026-12-24T02:16 Active/Successful | errors 0 inv 0 | 1 stale output(s) 32-32 h: data/dealer-survey.json
- `11:24:10`   powell-pivot [NOT INVOKED]: x86_64 modified 2026-09-09T03:34 Active/Successful | errors 0 inv 0 | 1 stale output(s) 39-39 h: data/powell-pivot.json
- `11:24:10`   readthrough: x86_64 modified 2026-12-24T10:56 Active/Successful | errors 0 inv 1 | 1 stale output(s) 34-34 h: data/readthrough-state.json
- `11:24:10`   repo [arm64 Dec 24]: arm64 modified 2026-12-25T04:05 Active/Successful | errors 0 inv 1 | 4 stale output(s) 40-53 h: data/warm/official-yields/de-10y-bbk.json, data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json, data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json, data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json
- `11:24:10`   sellside-views [NOT INVOKED]: x86_64 modified 2026-12-07T22:14 Active/Successful | errors 0 inv 0 | 1 stale output(s) 45-45 h: data/sellside-views.json
- `11:24:10`   signal-halflife [NOT INVOKED]: x86_64 modified 2026-12-23T21:33 Active/Successful | errors 0 inv 0 | 2 stale output(s) 36-36 h: data/history/signal-halflife-history.json, data/signal-halflife.json
- `11:24:10`   smart-wake [NOT INVOKED]: x86_64 modified 2026-09-09T01:57 Active/Successful | errors 0 inv 0 | 1 stale output(s) 48-48 h: data/smart-wake.json
- `11:24:10`   spx-beaters [NOT INVOKED]: x86_64 modified 2026-12-24T11:05 Active/Successful | errors 0 inv 0 | 1 stale output(s) 35-35 h: data/spx-beaters.json
- `11:24:10`   stealth-flow [NOT INVOKED]: x86_64 modified 2026-12-22T03:42 Active/Successful | errors 0 inv 0 | 1 stale output(s) 38-38 h: data/stealth-flow.json
- `11:24:10`   supply-chain-graph: x86_64 modified 2026-12-24T11:08 Active/Successful | errors 0 inv 1 | 1 stale output(s) 37-37 h: data/polygon-related-graph.json
- `11:24:10`   symdir [arm64 Dec 24]: arm64 modified 2026-12-25T02:54 Active/Successful | errors 0 inv 36603 | 1 stale output(s) 45-45 h: data/warm/free-lanes/cmc-topn.json.gz
- `11:24:10`   theme-cascade-backtest [NOT INVOKED]: x86_64 modified 2026-12-22T03:46 Active/Successful | errors 0 inv 0 | 1 stale output(s) 37-37 h: data/theme-cascade-backtest.json
- `11:24:10`   usgov-direct: x86_64 modified 2026-09-18T20:56 Active/Successful | errors 0 inv 1 | 4 stale output(s) 45-45 h: data/_state/bea-walk.json, data/warm/usgov/bea/parameter-map.json, data/warm/usgov/bea/catalog.json, data/warm/usgov/bea/nipa-t10101.json.gz
- `11:24:10`   whales [NOT INVOKED]: x86_64 modified 2026-12-24T02:40 Active/Successful | errors 0 inv 0 | 1 stale output(s) 33-33 h: data/whales.json
## B. reading

- `11:24:10` ⚠ 2 engine(s) moved to arm64 on Dec 24 own a stale output AND erred since: justhodl-fifx-vol-migration, justhodl-ka-metrics - a candidate for the processor change (a build session's call: config.json architectures back to x86_64 for that engine, or ops_17211_cheaper_processors.py --undo)
- `11:24:10` ⚠ 3 owner engine(s) erred in the last 26 h (any processor): boom-stage, fifx-vol-migration, ka-metrics
- `11:24:10` 20 owner engine(s) were not invoked at all in 26 h (schedule gaps, weeklies, holiday-gated or disabled triggers): accum-composite, alpha-calibrator, bagger-engine, bloomberg-v8, brain-compiler, chart-vision, distribution-composite, fi-census, forced-selling-bounce, fundamental-census, inventory-drawdown, nyfed-dealer-survey, powell-pivot, sellside-views, signal-halflife, smart-wake, spx-beaters, stealth-flow, theme-cascade-backtest, whales
- `11:24:10` ✅ stale outputs 54 across 41 engines; arm64+erred 2; erred 3; not invoked 20

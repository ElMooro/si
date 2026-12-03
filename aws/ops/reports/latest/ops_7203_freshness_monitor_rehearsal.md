# ops 7203 - dry run: freshness monitor 3.1.0 with the engine directory 1.1.0 (nothing written, nothing sent)

**Status:** success  
**Duration:** 232.2s  
**Finished:** 2026-12-03T13:46:24+00:00  

## Data

| b_findings | b_fresh | b_seconds | c_findings | c_fresh | c_seconds | directory_build_s | findings_with_live_schedule | scheduler_with_expression | scheduler_without_expression |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  | 25.2 |  | 390 | 0 |
| 429 | 1005 | 115 |  |  |  |  |  |  |  |
|  |  |  | 398 | 1027 | 92 |  |  |  |  |
|  |  |  |  |  |  |  | 147 |  |  |

## Log
## A. the engine directory as 1.1.0 would write it (built in memory)

- `13:42:57` built in 25.2 s: version 1.1.0, 943 engines, 804 scheduled, 614,571 B
- `13:42:57` enabled entries: {"events with expression": 479, "scheduler with expression": 390} | Scheduler time zones: {"UTC": 384, "America/New_York": 6}
- `13:42:57` this morning's real report: 2026-12-03T07:59:17.863584+00:00 | {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}
## B. the monitor on today's directory (1.0.0 - what the release's quiet run sees)

- `13:44:52`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_134257
- `13:44:52`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `13:44:52`   monitor: [freshness-monitor] schedules=453 documents_with_writer=1455
- `13:44:52`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `13:44:52`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1005  invalid/empty=0  source_stale=276  missing=34
- `13:44:52`   monitor: [freshness-monitor] findings=429 with_live_schedule=94 new=2 cleared=37 unverified=149 compared=True
- `13:44:52`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `13:44:52` ran 115 s (limit 300 s), runner memory high-water 227 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 578, \"fresh\": 1005, \"alerts\": 2, \"suppressed\": 576, \"elapsed_s\": 114.59, \"artifact_size_bytes\": 1098492, \"output_key\": \"data
- `13:44:52` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121610, "data/_freshness-monitor.json": 1098492}
- `13:44:52` states: {"FRESH": 1005, "SOURCE_STALE": 276, "UNKNOWN": 268, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 2
- `13:44:52` changed state against this morning: {"UNKNOWN->FRESH": 40, "SOURCE_STALE->FRESH": 27, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "FRESH->SOURCE_STALE": 1, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `13:44:52` fresh this morning, not fresh now (1): data/finviz-signals.json [SOURCE_STALE/SOURCE_TIME_STALE, 16.68 h]
- `13:44:52` limit each document is held to: {"39 h (flat)": 1502, "121-260 h": 28, "40-120 h": 27, "under 39 h (hand-set)": 17, "over 260 h": 9}
- `13:44:52` rows naming their engine: 1288 of 1583
- `13:44:52`     data/global-flow-map-funds.json: FRESH / None | written 14.06 h, own date 14.09 h, limit 39 h | validated True | engine None
- `13:44:52`     data/global-flow-map-history.json: FRESH / None | written 14.06 h, own date 14.09 h, limit 39 h | validated True | engine None
- `13:44:52`     data/global-flow-map.json: FRESH / None | written 14.06 h, own date 14.09 h, limit 39 h | validated True | engine None
- `13:44:52`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2577.8 h, own date 2577.8 h, limit 39 h | validated True | engine justhodl-industry-case
- `13:44:52`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.4 h, own date 10.4 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `13:44:52`     data/strength.json: FRESH / None | written 10.06 h, own date 10.07 h, limit 39 h | validated True | engine None
- `13:44:52`     data/ciss-stress.json: FRESH / None | written 6.48 h, own date 6.49 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `13:44:52`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 61.82 h, own date 61.86 h, limit 39 h | validated True | engine None
- `13:44:52`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.43 h, own date 62.44 h, limit 39 h | validated True | engine None
- `13:44:52`     data/warroom-weights.json: SOURCE_STALE / SOURCE_TIME_STALE | written 54.56 h, own date 54.56 h, limit 39 h | validated True | engine justhodl-warroom-weights
- `13:44:52`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.05 h, own date 1647.85 h, limit 39 h | validated True | engine justhodl-share-flows
- `13:44:52`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2048.99 h, own date 2048.99 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `13:44:52`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.03 h, own date 1144.05 h, limit 39 h | validated True | engine justhodl-dark-pool
- `13:44:52` not valid / empty now (0): []
- `13:44:52` FINDINGS (missing, unreadable, dated or written too long ago): 429 | unverified only: 149
- `13:44:52` NOTICE THAT WOULD GO OUT - subject: Freshness: 2 new, 429 open, 37 cleared
- `13:44:52`     | 🕰️ *FRESHNESS MONITOR* — 2 newly overdue since the last run, 37 cleared
- `13:44:52`     | Open in all: 429 of 1583 tracked documents (94 of them written by an engine with a live schedule). 149 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `13:44:52`     | 🟡 `data/finviz-signals.json` [SOURCE_STALE] <- justhodl-finviz-signals
- `13:44:52`     |      its own date is 17 h old; written 17 h ago (limit 15 h)
- `13:44:52`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `13:44:52`     |      written 40 h ago (limit 39 h)
- `13:44:52`     | 
- `13:44:52`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `13:44:52`     | 🔴 `data/a2a/inbox/claude-audit.json` [SOURCE_STALE] <- justhodl-backend-agent
- `13:44:52`     |      its own date is 2828 h old; written 4 h ago (limit 39 h)
- `13:44:52`     | 🔴 `data/a2a/inbox/claude.json` [SOURCE_STALE] <- justhodl-backend-agent
- `13:44:52`     |      its own date is 2828 h old; written 4 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/best-setups.json` [SOURCE_STALE] <- justhodl-best-setups
- `13:44:52`     |      its own date is 86 h old; written 14 h ago (limit 39 h)
- `13:44:52`     | 🔴 `data/dealer-survey.json` [SOURCE_STALE] <- justhodl-nyfed-dealer-survey
- `13:44:52`     |      its own date is 5275 h old; written 45 h ago (limit 183 h)
- `13:44:52`     | 🟡 `data/warm/usgov/bea/parameter-map.json` [SOURCE_STALE] <- justhodl-usgov-direct
- `13:44:52`     |      its own date is 48 h old; written 48 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/warm/usgov/bea/catalog.json` [UNKNOWN] <- justhodl-usgov-direct
- `13:44:52`     |      written 48 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:44:52`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:44:52`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:44:52`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json` [UNKNOWN] <- justhodl-repo
- `13:44:52`     |      written 80 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:44:52`     |      written 80 h ago (limit 39 h)
- `13:44:52`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:44:52`     |      written 80 h ago (limit 39 h)
- `13:44:52`     | 
- `13:44:52`     | _+415 more, see data/_freshness-monitor.json_
- `13:44:52` alert history as it would be kept: 1720 entries, _standing set
## C. the monitor on the 1.1.0 directory (what tomorrow's own run sees)

- `13:46:24`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_134452
- `13:46:24`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `13:46:24`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1455
- `13:46:24`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `13:46:24`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1027  invalid/empty=0  source_stale=254  missing=34
- `13:46:24`   monitor: [freshness-monitor] findings=398 with_live_schedule=140 new=2 cleared=68 unverified=158 compared=True
- `13:46:24`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `13:46:24` ran 92 s (limit 300 s), runner memory high-water 278 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 556, \"fresh\": 1027, \"alerts\": 2, \"suppressed\": 554, \"elapsed_s\": 91.79, \"artifact_size_bytes\": 1075107, \"output_key\": \"data/
- `13:46:24` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121611, "data/_freshness-monitor.json": 1075107}
- `13:46:24` states: {"FRESH": 1027, "UNKNOWN": 268, "SOURCE_STALE": 254, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 2
- `13:46:24` changed state against this morning: {"SOURCE_STALE->FRESH": 49, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "FRESH->SOURCE_STALE": 1, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `13:46:24` fresh this morning, not fresh now (1): data/finviz-signals.json [SOURCE_STALE/SOURCE_TIME_STALE, 16.71 h]
- `13:46:24` limit each document is held to: {"39 h (flat)": 1463, "121-260 h": 55, "40-120 h": 30, "over 260 h": 18, "under 39 h (hand-set)": 17}
- `13:46:24` rows naming their engine: 1288 of 1583
- `13:46:24`     data/global-flow-map-funds.json: FRESH / None | written 14.09 h, own date 14.12 h, limit 39 h | validated True | engine None
- `13:46:24`     data/global-flow-map-history.json: FRESH / None | written 14.09 h, own date 14.12 h, limit 39 h | validated True | engine None
- `13:46:24`     data/global-flow-map.json: FRESH / None | written 14.09 h, own date 14.12 h, limit 39 h | validated True | engine None
- `13:46:24`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2577.82 h, own date 2577.83 h, limit 39 h | validated True | engine justhodl-industry-case
- `13:46:24`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.43 h, own date 10.43 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `13:46:24`     data/strength.json: FRESH / None | written 10.09 h, own date 10.1 h, limit 39 h | validated True | engine None
- `13:46:24`     data/ciss-stress.json: FRESH / None | written 6.51 h, own date 6.52 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `13:46:24`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 61.85 h, own date 61.89 h, limit 39 h | validated True | engine None
- `13:46:24`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.46 h, own date 62.47 h, limit 39 h | validated True | engine None
- `13:46:24`     data/warroom-weights.json: FRESH / None | written 54.59 h, own date 54.59 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `13:46:24`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.08 h, own date 1647.88 h, limit 39 h | validated True | engine justhodl-share-flows
- `13:46:24`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.02 h, own date 2049.02 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `13:46:24`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.06 h, own date 1144.08 h, limit 39 h | validated True | engine justhodl-dark-pool
- `13:46:24` not valid / empty now (0): []
- `13:46:24` FINDINGS (missing, unreadable, dated or written too long ago): 398 | unverified only: 158
- `13:46:24` NOTICE THAT WOULD GO OUT - subject: Freshness: 2 new, 398 open, 68 cleared
- `13:46:24`     | 🕰️ *FRESHNESS MONITOR* — 2 newly overdue since the last run, 68 cleared
- `13:46:24`     | Open in all: 398 of 1583 tracked documents (140 of them written by an engine with a live schedule). 158 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `13:46:24`     | 🟡 `data/finviz-signals.json` [SOURCE_STALE] <- justhodl-finviz-signals
- `13:46:24`     |      its own date is 17 h old; written 17 h ago (limit 15 h)
- `13:46:24`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `13:46:24`     |      written 40 h ago (limit 39 h)
- `13:46:24`     | 
- `13:46:24`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `13:46:24`     | 🔴 `data/a2a/inbox/claude-audit.json` [SOURCE_STALE] <- justhodl-backend-agent
- `13:46:24`     |      its own date is 2828 h old; written 4 h ago (limit 39 h)
- `13:46:24`     | 🔴 `data/a2a/inbox/claude.json` [SOURCE_STALE] <- justhodl-backend-agent
- `13:46:24`     |      its own date is 2828 h old; written 4 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/best-setups.json` [SOURCE_STALE] <- justhodl-best-setups
- `13:46:24`     |      its own date is 86 h old; written 14 h ago (limit 39 h)
- `13:46:24`     | 🔴 `data/dealer-survey.json` [SOURCE_STALE] <- justhodl-nyfed-dealer-survey
- `13:46:24`     |      its own date is 5275 h old; written 45 h ago (limit 183 h)
- `13:46:24`     | 🟡 `data/warm/usgov/bea/parameter-map.json` [SOURCE_STALE] <- justhodl-usgov-direct
- `13:46:24`     |      its own date is 48 h old; written 48 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/warm/usgov/bea/catalog.json` [UNKNOWN] <- justhodl-usgov-direct
- `13:46:24`     |      written 48 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:46:24`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:46:24`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:46:24`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/compound-history.json` [UNKNOWN] <- justhodl-compound-aggregator
- `13:46:24`     |      written 64 h ago (limit 39 h)
- `13:46:24`     | 🟡 `data/warm/imf-full/_state/state.json` [SOURCE_STALE] <- justhodl-imf-full
- `13:46:24`     |      its own date is 242 h old; written 74 h ago (limit 183 h)
- `13:46:24`     | 🟡 `data/fundgraph/symdir2.json` [SOURCE_STALE] <- justhodl-fundamental-graphs
- `13:46:24`     |      its own date is 76 h old; written 76 h ago (limit 39 h)
- `13:46:24`     | 
- `13:46:24`     | _+384 more, see data/_freshness-monitor.json_
- `13:46:24` alert history as it would be kept: 1720 entries, _standing set
## D. open findings whose engine has a live schedule (the ones that should be refreshing)

- `13:46:24` 147 finding(s) with a live schedule; by state {"SOURCE_STALE": 65, "UNKNOWN": 64, "MISSING": 18}
- `13:46:24`     data/a2a/inbox/claude-audit.json [SOURCE_STALE] written 4.41 h, own date 2827.85 h, limit 39 h <- justhodl-backend-agent
- `13:46:24`     data/a2a/inbox/claude.json [SOURCE_STALE] written 4.41 h, own date 2827.85 h, limit 39 h <- justhodl-backend-agent
- `13:46:24`     data/best-setups.json [SOURCE_STALE] written 14.03 h, own date 85.75 h, limit 39 h <- justhodl-best-setups
- `13:46:24`     data/eurodollar-stress.json [SOURCE_STALE] written 15.95 h, own date 15.95 h, limit 4 h <- justhodl-eurodollar-stress
- `13:46:24`     data/finviz-signals.json [SOURCE_STALE] written 16.71 h, own date 16.71 h, limit 15 h <- justhodl-finviz-signals
- `13:46:24`     data/retail-sentiment.json [SOURCE_STALE] written 18.58 h, own date 18.58 h, limit 3 h <- justhodl-retail-sentiment
- `13:46:24`     data/sector-rotation.json [SOURCE_STALE] written 19.12 h, own date 19.12 h, limit 10 h <- justhodl-sector-rotation
- `13:46:24`     data/ecb-derived.json [SOURCE_STALE] written 22.2 h, own date 22.25 h, limit 12 h <- justhodl-ecb-derived
- `13:46:24`     data/readthrough-state.json [UNKNOWN] written 39.57 h, own date None h, limit 39 h <- justhodl-readthrough
- `13:46:24`     data/dealer-survey.json [SOURCE_STALE] written 45.01 h, own date 5275.02 h, limit 183 h <- justhodl-nyfed-dealer-survey
- `13:46:24`     data/warm/usgov/bea/catalog.json [UNKNOWN] written 47.75 h, own date None h, limit 39 h <- justhodl-usgov-direct
- `13:46:24`     data/warm/usgov/bea/parameter-map.json [SOURCE_STALE] written 47.75 h, own date 47.75 h, limit 39 h <- justhodl-usgov-direct
- `13:46:24`     data/fabric-events.json [SOURCE_STALE] written 61.57 h, own date 61.58 h, limit 39 h <- justhodl-signal-fabric
- `13:46:24`     data/feature-bus.json [SOURCE_STALE] written 61.57 h, own date 61.58 h, limit 39 h <- justhodl-signal-fabric
- `13:46:24`     data/signal-fabric.json [SOURCE_STALE] written 61.58 h, own date 61.59 h, limit 39 h <- justhodl-signal-fabric
- `13:46:24`     data/compound-history.json [UNKNOWN] written 64.49 h, own date None h, limit 39 h <- justhodl-compound-aggregator
- `13:46:24`     data/warm/imf-full/_state/state.json [SOURCE_STALE] written 73.83 h, own date 242.33 h, limit 183 h <- justhodl-imf-full
- `13:46:24`     data/fundgraph/symdir2.json [SOURCE_STALE] written 76.34 h, own date 76.34 h, limit 39 h <- justhodl-fundamental-graphs
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json [UNKNOWN] written 79.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json [UNKNOWN] written 79.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json [UNKNOWN] written 79.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json [UNKNOWN] written 79.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/history/rebalance-eventstudy.json [UNKNOWN] written 87.19 h, own date None h, limit 39 h <- justhodl-rebalance-radar
- `13:46:24`     data/katlin-backtest.json [SOURCE_STALE] written 100.11 h, own date 100.11 h, limit 39 h <- justhodl-katlin
- `13:46:24`     data/fortress-backtest.json [SOURCE_STALE] written 100.68 h, own date 100.68 h, limit 57 h <- justhodl-fortress
- `13:46:24`     data/symdir/fred-titles.json [UNKNOWN] written 141.47 h, own date None h, limit 39 h <- justhodl-symdir
- `13:46:24`     sec/company-tickers.json [UNKNOWN] written 207.68 h, own date None h, limit 39 h <- justhodl-deal-scanner
- `13:46:24`     data/cryptoquant-onchain.json [SOURCE_STALE] written 208.63 h, own date 208.67 h, limit 39 h <- justhodl-cryptoquant
- `13:46:24`     data/cryptoquant-series.json [SOURCE_STALE] written 208.63 h, own date 208.67 h, limit 39 h <- justhodl-cryptoquant
- `13:46:24`     data/config/cryptoquant-spec.json [UNKNOWN] written 208.65 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:46:24`     data/history/alt-px-cm.json [UNKNOWN] written 208.65 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:46:24`     data/history/cryptoquant.json [UNKNOWN] written 208.65 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:46:24`     data/warm/imf-full/manifest.json [SOURCE_STALE] written 242.33 h, own date 242.33 h, limit 183 h <- justhodl-imf-full
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json [UNKNOWN] written 271.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json [UNKNOWN] written 271.6 h, own date None h, limit 39 h <- justhodl-repo
- `13:46:24`     data/feed-catalog.json [SOURCE_STALE] written 366.74 h, own date 366.74 h, limit 39 h <- justhodl-feed-catalog
- `13:46:24`     data/history/bond-crisis-analogs.json [UNKNOWN] written 405.84 h, own date None h, limit 39 h <- justhodl-bond-desk
- `13:46:24`     data/10kq-filings.json [SOURCE_STALE] written 416.61 h, own date 416.61 h, limit 39 h <- justhodl-sec-10kq
- `13:46:24`     data/china-liquidity-history.json [SOURCE_STALE] written 503.23 h, own date 503.25 h, limit 39 h <- justhodl-china-liquidity
- `13:46:24`     data/china-liquidity.json [SOURCE_STALE] written 503.23 h, own date 503.25 h, limit 39 h <- justhodl-china-liquidity
- `13:46:24`     pboc/afre-flow-cache.json [UNKNOWN] written 503.24 h, own date None h, limit 39 h <- justhodl-china-liquidity
- `13:46:24`     data/signal-genealogy-research/current.json [SOURCE_STALE] written 864.16 h, own date 864.25 h, limit 39 h <- justhodl-signal-genealogy
- `13:46:24`     data/positioning-analog.json [SOURCE_STALE] written 927.08 h, own date 927.08 h, limit 39 h <- justhodl-positioning-analog
- `13:46:24`     data/causality-discoveries.json [SOURCE_STALE] written 1031.26 h, own date 1031.26 h, limit 39 h <- justhodl-causality-scanner
- `13:46:24`     data/dark-pool.json [SOURCE_STALE] written 1144.06 h, own date 1144.08 h, limit 39 h <- justhodl-dark-pool
- `13:46:24`     data/miss-calibrator-proposals.json [SOURCE_STALE] written 1146.01 h, own date 1146.01 h, limit 76 h <- justhodl-miss-calibrator
- `13:46:24`     data/treasury-auctions.json [UNKNOWN] written 1152.59 h, own date None h, limit 39 h <- justhodl-sovereign-fiscal
- `13:46:24`     data/history-index.json [SOURCE_STALE] written 1245.76 h, own date 1245.76 h, limit 39 h <- justhodl-history-snapshotter
- `13:46:24`     analytics/backtest_results.json [SOURCE_STALE] written 1249.41 h, own date 1249.41 h, limit 39 h <- justhodl-research-backtest
- `13:46:24`     data/estimate-revisions.json [SOURCE_STALE] written 1297.74 h, own date 1297.74 h, limit 39 h <- justhodl-estimate-revisions
- `13:46:24`     config/engine-contracts.json [SOURCE_STALE] written 1339.52 h, own date 1339.52 h, limit 39 h <- justhodl-contract-gate
- `13:46:24`     data/position-sizing.json [SOURCE_STALE] written 1550.22 h, own date 1550.22 h, limit 39 h <- justhodl-position-sizer
- `13:46:24`     data/trade-monitor-snapshots.json [SOURCE_STALE] written 1583.42 h, own date 1583.42 h, limit 39 h <- justhodl-trade-ticket-monitor
- `13:46:24`     data/trade-tickets-ai-rationale.json [SOURCE_STALE] written 1585.68 h, own date 1585.68 h, limit 39 h <- justhodl-ticket-ai-rationale
- `13:46:24`     data/catalyst-clusters.json [SOURCE_STALE] written 1607.5 h, own date 1607.5 h, limit 39 h <- justhodl-catalyst-clusters
- `13:46:24`     estimate-revisions/state.json [SOURCE_STALE] written 1609.76 h, own date 1609.76 h, limit 39 h <- justhodl-estimate-revisions
- `13:46:24`     data/share-flows.json [SOURCE_STALE] written 1632.08 h, own date 1647.88 h, limit 39 h <- justhodl-share-flows
- `13:46:24`     data/etf-desk-research/migration.json [UNKNOWN] written 1754.84 h, own date None h, limit 39 h <- justhodl-etf-global-desk
- `13:46:24`     data/etf-holdings-research/migration.json [UNKNOWN] written 1757.26 h, own date None h, limit 39 h <- justhodl-etf-constituents,justhodl-flow-lookthrough
- `13:46:24`     data/provider-flow-research/migration.json [UNKNOWN] written 1758.82 h, own date None h, limit 39 h <- justhodl-capital-flow-radar,justhodl-etf-fund-flows
- `13:46:24` report as it would be published: 1,075,107 B, fields ['coverage', 'declared_absent_never_seen', 'elapsed_s', 'full_expected_coverage', 'generated_at', 'invalid_or_empty', 'manifest_rules', 'missing', 'n_alerts_raised', 'n_alerts_suppressed', 'n_fresh', 'n_invalid_or_empty', 'n_keys_tracked', 'n_missing', 'n_source_stale', 'n_stale', 'n_unknown', 'notifications_suppressed', 'publication', 'results', 'schema_version', 'semantics', 'sns_sent', 'source_stale', 'source_stale_top_50', 'stale', 'stale_top_50', 'status', 'summary_limits', 'telegram_sent', 'thresholds', 'unknown', 'version']
- `13:46:24` ✅ dry run complete: nothing written, nothing sent

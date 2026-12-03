# ops 7203 - dry run: freshness monitor 3.1.0 with the engine directory 1.1.0 (nothing written, nothing sent)

**Status:** success  
**Duration:** 507.1s  
**Finished:** 2026-12-03T13:58:25+00:00  

## Data

| b_findings | b_fresh | b_seconds | c_findings | c_fresh | c_seconds | directory_build_s | findings_with_live_schedule | scheduler_with_expression | scheduler_without_expression |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  | 65.0 |  | 390 | 0 |
| 425 | 1009 | 220 |  |  |  |  |  |  |  |
|  |  |  | 393 | 1032 | 221 |  |  |  |  |
|  |  |  |  |  |  |  | 142 |  |  |

## Log
## A. the engine directory as 1.1.0 would write it (built in memory)

- `13:51:03` built in 65.0 s: version 1.1.0, 943 engines, 804 scheduled, 614,571 B
- `13:51:03` enabled entries: {"events with expression": 479, "scheduler with expression": 390} | Scheduler time zones: {"UTC": 384, "America/New_York": 6}
- `13:51:04` this morning's real report: 2026-12-03T07:59:17.863584+00:00 | {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}
## B. the monitor on today's directory (1.0.0 - what the release's quiet run sees)

- `13:54:44`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_135104
- `13:54:44`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `13:54:44`   monitor: [freshness-monitor] schedules=453 documents_with_writer=1455
- `13:54:44`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `13:54:44`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1009  invalid/empty=0  source_stale=272  missing=34
- `13:54:44`   monitor: [freshness-monitor] findings=425 with_live_schedule=96 new=2 cleared=41 unverified=149 compared=True
- `13:54:44`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `13:54:44` ran 220 s (limit 300 s), runner memory high-water 227 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 574, \"fresh\": 1009, \"alerts\": 2, \"suppressed\": 572, \"elapsed_s\": 219.98, \"artifact_size_bytes\": 1094274, \"output_key\": \"data
- `13:54:44` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121611, "data/_freshness-monitor.json": 1094274}
- `13:54:44` states: {"FRESH": 1009, "SOURCE_STALE": 272, "UNKNOWN": 268, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 2
- `13:54:44` changed state against this morning: {"UNKNOWN->FRESH": 40, "SOURCE_STALE->FRESH": 31, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "FRESH->SOURCE_STALE": 1, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `13:54:44` fresh this morning, not fresh now (1): data/finviz-signals.json [SOURCE_STALE/SOURCE_TIME_STALE, 16.83 h]
- `13:54:44` limit each document is held to: {"39 h (flat)": 1511, "121-260 h": 28, "40-120 h": 27, "over 260 h": 9, "under 39 h (hand-set)": 8}
- `13:54:44` rows naming their engine: 1289 of 1583
- `13:54:44`     data/global-flow-map-funds.json: FRESH / None | written 14.2 h, own date 14.23 h, limit 39 h | validated True | engine None
- `13:54:44`     data/global-flow-map-history.json: FRESH / None | written 14.2 h, own date 14.23 h, limit 39 h | validated True | engine None
- `13:54:44`     data/global-flow-map.json: FRESH / None | written 14.2 h, own date 14.23 h, limit 39 h | validated True | engine None
- `13:54:44`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2577.94 h, own date 2577.94 h, limit 39 h | validated True | engine justhodl-industry-case
- `13:54:44`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.57 h, own date 10.57 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `13:54:44`     data/strength.json: FRESH / None | written 10.21 h, own date 10.22 h, limit 39 h | validated True | engine None
- `13:54:44`     data/ciss-stress.json: FRESH / None | written 6.62 h, own date 6.63 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `13:54:44`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 61.97 h, own date 62.0 h, limit 39 h | validated True | engine None
- `13:54:44`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.58 h, own date 62.58 h, limit 39 h | validated True | engine None
- `13:54:44`     data/warroom-weights.json: SOURCE_STALE / SOURCE_TIME_STALE | written 54.71 h, own date 54.71 h, limit 39 h | validated True | engine justhodl-warroom-weights
- `13:54:44`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.2 h, own date 1648.0 h, limit 39 h | validated True | engine justhodl-share-flows
- `13:54:44`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.13 h, own date 2049.13 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `13:54:44`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.17 h, own date 1144.19 h, limit 39 h | validated True | engine justhodl-dark-pool
- `13:54:44` not valid / empty now (0): []
- `13:54:44` FINDINGS (missing, unreadable, dated or written too long ago): 425 | unverified only: 149
- `13:54:44` NOTICE THAT WOULD GO OUT - subject: Freshness: 2 new, 425 open, 41 cleared
- `13:54:44`     | 🕰️ *FRESHNESS MONITOR* — 2 newly overdue since the last run, 41 cleared
- `13:54:44`     | Open in all: 425 of 1583 tracked documents (96 of them written by an engine with a live schedule). 149 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `13:54:44`     | 🟡 `data/finviz-signals.json` [SOURCE_STALE] <- justhodl-finviz-signals
- `13:54:44`     |      its own date is 17 h old; written 17 h ago (limit 15 h)
- `13:54:44`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `13:54:44`     |      written 40 h ago (limit 39 h)
- `13:54:44`     | 
- `13:54:44`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `13:54:44`     | 🟡 `data/warm/usgov/bea/parameter-map.json` [SOURCE_STALE] <- justhodl-usgov-direct
- `13:54:44`     |      its own date is 48 h old; written 48 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/warm/usgov/bea/catalog.json` [UNKNOWN] <- justhodl-usgov-direct
- `13:54:44`     |      written 48 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:54:44`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:54:44`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:54:44`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json` [UNKNOWN] <- justhodl-repo
- `13:54:44`     |      written 80 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:54:44`     |      written 80 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:54:44`     |      written 80 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:54:44`     |      written 80 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/best-setups.json` [SOURCE_STALE] <- justhodl-best-setups
- `13:54:44`     |      its own date is 86 h old; written 14 h ago (limit 39 h)
- `13:54:44`     | 🟡 `data/history/rebalance-eventstudy.json` [UNKNOWN] <- justhodl-rebalance-radar
- `13:54:44`     |      written 87 h ago (limit 39 h)
- `13:54:44`     | 🔴 `sec/company-tickers.json` [UNKNOWN] <- justhodl-deal-scanner
- `13:54:44`     |      written 208 h ago (limit 39 h)
- `13:54:44`     | 
- `13:54:44`     | _+411 more, see data/_freshness-monitor.json_
- `13:54:44` alert history as it would be kept: 1720 entries, _standing set
## C. the monitor on the 1.1.0 directory (what tomorrow's own run sees)

- `13:58:25`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_135444
- `13:58:25`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `13:58:25`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1455
- `13:58:25`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `13:58:25`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1032  invalid/empty=0  source_stale=249  missing=34
- `13:58:25`   monitor: [freshness-monitor] findings=393 with_live_schedule=142 new=1 cleared=72 unverified=158 compared=True
- `13:58:25`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `13:58:25` ran 221 s (limit 300 s), runner memory high-water 251 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 551, \"fresh\": 1032, \"alerts\": 1, \"suppressed\": 550, \"elapsed_s\": 221.0, \"artifact_size_bytes\": 1069786, \"output_key\": \"data/
- `13:58:25` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121611, "data/_freshness-monitor.json": 1069786}
- `13:58:25` states: {"FRESH": 1032, "UNKNOWN": 268, "SOURCE_STALE": 249, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 1
- `13:58:25` changed state against this morning: {"SOURCE_STALE->FRESH": 53, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `13:58:25` fresh this morning, not fresh now (0): 
- `13:58:25` limit each document is held to: {"39 h (flat)": 1480, "121-260 h": 55, "40-120 h": 30, "over 260 h": 18}
- `13:58:25` rows naming their engine: 1289 of 1583
- `13:58:25`     data/global-flow-map-funds.json: FRESH / None | written 14.26 h, own date 14.3 h, limit 39 h | validated True | engine None
- `13:58:25`     data/global-flow-map-history.json: FRESH / None | written 14.26 h, own date 14.3 h, limit 39 h | validated True | engine None
- `13:58:25`     data/global-flow-map.json: FRESH / None | written 14.26 h, own date 14.3 h, limit 39 h | validated True | engine None
- `13:58:25`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2578.0 h, own date 2578.0 h, limit 39 h | validated True | engine justhodl-industry-case
- `13:58:25`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.63 h, own date 10.63 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `13:58:25`     data/strength.json: FRESH / None | written 10.27 h, own date 10.28 h, limit 39 h | validated True | engine None
- `13:58:25`     data/ciss-stress.json: FRESH / None | written 6.68 h, own date 6.69 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `13:58:25`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.03 h, own date 62.06 h, limit 39 h | validated True | engine None
- `13:58:25`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.64 h, own date 62.64 h, limit 39 h | validated True | engine None
- `13:58:25`     data/warroom-weights.json: FRESH / None | written 54.77 h, own date 54.77 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `13:58:25`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.26 h, own date 1648.06 h, limit 39 h | validated True | engine justhodl-share-flows
- `13:58:25`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.19 h, own date 2049.19 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `13:58:25`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.23 h, own date 1144.25 h, limit 39 h | validated True | engine justhodl-dark-pool
- `13:58:25` not valid / empty now (0): []
- `13:58:25` FINDINGS (missing, unreadable, dated or written too long ago): 393 | unverified only: 158
- `13:58:25` NOTICE THAT WOULD GO OUT - subject: Freshness: 1 new, 393 open, 72 cleared
- `13:58:25`     | 🕰️ *FRESHNESS MONITOR* — 1 newly overdue since the last run, 72 cleared
- `13:58:25`     | Open in all: 393 of 1583 tracked documents (142 of them written by an engine with a live schedule). 158 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `13:58:25`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `13:58:25`     |      written 40 h ago (limit 39 h)
- `13:58:25`     | 
- `13:58:25`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `13:58:25`     | 🟡 `data/warm/usgov/bea/parameter-map.json` [SOURCE_STALE] <- justhodl-usgov-direct
- `13:58:25`     |      its own date is 48 h old; written 48 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/warm/usgov/bea/catalog.json` [UNKNOWN] <- justhodl-usgov-direct
- `13:58:25`     |      written 48 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:58:25`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:58:25`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `13:58:25`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/compound-history.json` [UNKNOWN] <- justhodl-compound-aggregator
- `13:58:25`     |      written 65 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/fundgraph/symdir2.json` [SOURCE_STALE] <- justhodl-fundamental-graphs
- `13:58:25`     |      its own date is 77 h old; written 77 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json` [UNKNOWN] <- justhodl-repo
- `13:58:25`     |      written 80 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:58:25`     |      written 80 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:58:25`     |      written 80 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `13:58:25`     |      written 80 h ago (limit 39 h)
- `13:58:25`     | 🟡 `data/best-setups.json` [SOURCE_STALE] <- justhodl-best-setups
- `13:58:25`     |      its own date is 86 h old; written 14 h ago (limit 39 h)
- `13:58:25`     | 
- `13:58:25`     | _+380 more, see data/_freshness-monitor.json_
- `13:58:25` alert history as it would be kept: 1720 entries, _standing set
## D. open findings whose engine has a live schedule (the ones that should be refreshing)

- `13:58:25` 142 finding(s) with a live schedule; by state {"SOURCE_STALE": 60, "UNKNOWN": 64, "MISSING": 18}
- `13:58:25`     data/a2a/inbox/claude-audit.json [SOURCE_STALE] written 4.6 h, own date 2828.04 h, limit 39 h <- justhodl-backend-agent
- `13:58:25`     data/a2a/inbox/claude.json [SOURCE_STALE] written 4.6 h, own date 2828.04 h, limit 39 h <- justhodl-backend-agent
- `13:58:25`     data/best-setups.json [SOURCE_STALE] written 14.2 h, own date 85.92 h, limit 39 h <- justhodl-best-setups
- `13:58:25`     data/readthrough-state.json [UNKNOWN] written 39.75 h, own date None h, limit 39 h <- justhodl-readthrough
- `13:58:25`     data/dealer-survey.json [SOURCE_STALE] written 45.18 h, own date 5275.19 h, limit 183 h <- justhodl-nyfed-dealer-survey
- `13:58:25`     data/warm/usgov/bea/catalog.json [UNKNOWN] written 47.95 h, own date None h, limit 39 h <- justhodl-usgov-direct
- `13:58:25`     data/warm/usgov/bea/parameter-map.json [SOURCE_STALE] written 47.95 h, own date 47.95 h, limit 39 h <- justhodl-usgov-direct
- `13:58:25`     data/fabric-events.json [SOURCE_STALE] written 61.75 h, own date 61.75 h, limit 39 h <- justhodl-signal-fabric
- `13:58:25`     data/feature-bus.json [SOURCE_STALE] written 61.75 h, own date 61.75 h, limit 39 h <- justhodl-signal-fabric
- `13:58:25`     data/signal-fabric.json [SOURCE_STALE] written 61.76 h, own date 61.77 h, limit 39 h <- justhodl-signal-fabric
- `13:58:25`     data/compound-history.json [UNKNOWN] written 64.65 h, own date None h, limit 39 h <- justhodl-compound-aggregator
- `13:58:25`     data/warm/imf-full/_state/state.json [SOURCE_STALE] written 74.02 h, own date 242.52 h, limit 183 h <- justhodl-imf-full
- `13:58:25`     data/fundgraph/symdir2.json [SOURCE_STALE] written 76.53 h, own date 76.54 h, limit 39 h <- justhodl-fundamental-graphs
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json [UNKNOWN] written 79.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json [UNKNOWN] written 79.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json [UNKNOWN] written 79.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json [UNKNOWN] written 79.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/history/rebalance-eventstudy.json [UNKNOWN] written 87.38 h, own date None h, limit 39 h <- justhodl-rebalance-radar
- `13:58:25`     data/katlin-backtest.json [SOURCE_STALE] written 100.29 h, own date 100.29 h, limit 39 h <- justhodl-katlin
- `13:58:25`     data/fortress-backtest.json [SOURCE_STALE] written 100.86 h, own date 100.86 h, limit 57 h <- justhodl-fortress
- `13:58:25`     data/symdir/fred-titles.json [UNKNOWN] written 141.67 h, own date None h, limit 39 h <- justhodl-symdir
- `13:58:25`     sec/company-tickers.json [UNKNOWN] written 207.87 h, own date None h, limit 39 h <- justhodl-deal-scanner
- `13:58:25`     data/cryptoquant-onchain.json [SOURCE_STALE] written 208.8 h, own date 208.84 h, limit 39 h <- justhodl-cryptoquant
- `13:58:25`     data/cryptoquant-series.json [SOURCE_STALE] written 208.8 h, own date 208.84 h, limit 39 h <- justhodl-cryptoquant
- `13:58:25`     data/config/cryptoquant-spec.json [UNKNOWN] written 208.84 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:58:25`     data/history/alt-px-cm.json [UNKNOWN] written 208.84 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:58:25`     data/history/cryptoquant.json [UNKNOWN] written 208.84 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `13:58:25`     data/warm/imf-full/manifest.json [SOURCE_STALE] written 242.52 h, own date 242.52 h, limit 183 h <- justhodl-imf-full
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json [UNKNOWN] written 271.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json [UNKNOWN] written 271.8 h, own date None h, limit 39 h <- justhodl-repo
- `13:58:25`     data/feed-catalog.json [SOURCE_STALE] written 366.92 h, own date 366.92 h, limit 39 h <- justhodl-feed-catalog
- `13:58:25`     data/history/bond-crisis-analogs.json [UNKNOWN] written 406.03 h, own date None h, limit 39 h <- justhodl-bond-desk
- `13:58:25`     data/10kq-filings.json [SOURCE_STALE] written 416.78 h, own date 416.78 h, limit 39 h <- justhodl-sec-10kq
- `13:58:25`     data/china-liquidity-history.json [SOURCE_STALE] written 503.39 h, own date 503.42 h, limit 39 h <- justhodl-china-liquidity
- `13:58:25`     data/china-liquidity.json [SOURCE_STALE] written 503.39 h, own date 503.42 h, limit 39 h <- justhodl-china-liquidity
- `13:58:25`     pboc/afre-flow-cache.json [UNKNOWN] written 503.43 h, own date None h, limit 39 h <- justhodl-china-liquidity
- `13:58:25`     data/signal-genealogy-research/current.json [SOURCE_STALE] written 864.36 h, own date 864.45 h, limit 39 h <- justhodl-signal-genealogy
- `13:58:25`     data/positioning-analog.json [SOURCE_STALE] written 927.26 h, own date 927.26 h, limit 39 h <- justhodl-positioning-analog
- `13:58:25`     data/causality-discoveries.json [SOURCE_STALE] written 1031.43 h, own date 1031.43 h, limit 39 h <- justhodl-causality-scanner
- `13:58:25`     data/dark-pool.json [SOURCE_STALE] written 1144.23 h, own date 1144.25 h, limit 39 h <- justhodl-dark-pool
- `13:58:25`     data/miss-calibrator-proposals.json [SOURCE_STALE] written 1146.19 h, own date 1146.19 h, limit 76 h <- justhodl-miss-calibrator
- `13:58:25`     data/treasury-auctions.json [UNKNOWN] written 1152.78 h, own date None h, limit 39 h <- justhodl-sovereign-fiscal
- `13:58:25`     data/history-index.json [SOURCE_STALE] written 1245.93 h, own date 1245.93 h, limit 39 h <- justhodl-history-snapshotter
- `13:58:25`     analytics/backtest_results.json [SOURCE_STALE] written 1249.61 h, own date 1249.61 h, limit 39 h <- justhodl-research-backtest
- `13:58:25`     data/estimate-revisions.json [SOURCE_STALE] written 1297.91 h, own date 1297.91 h, limit 39 h <- justhodl-estimate-revisions
- `13:58:25`     config/engine-contracts.json [SOURCE_STALE] written 1339.71 h, own date 1339.71 h, limit 39 h <- justhodl-contract-gate
- `13:58:25`     data/position-sizing.json [SOURCE_STALE] written 1550.4 h, own date 1550.4 h, limit 39 h <- justhodl-position-sizer
- `13:58:25`     data/trade-monitor-snapshots.json [SOURCE_STALE] written 1583.61 h, own date 1583.61 h, limit 39 h <- justhodl-trade-ticket-monitor
- `13:58:25`     data/trade-tickets-ai-rationale.json [SOURCE_STALE] written 1585.87 h, own date 1585.87 h, limit 39 h <- justhodl-ticket-ai-rationale
- `13:58:25`     data/catalyst-clusters.json [SOURCE_STALE] written 1607.67 h, own date 1607.67 h, limit 39 h <- justhodl-catalyst-clusters
- `13:58:25`     estimate-revisions/state.json [SOURCE_STALE] written 1609.95 h, own date 1609.95 h, limit 39 h <- justhodl-estimate-revisions
- `13:58:25`     data/share-flows.json [SOURCE_STALE] written 1632.26 h, own date 1648.06 h, limit 39 h <- justhodl-share-flows
- `13:58:25`     data/etf-desk-research/migration.json [UNKNOWN] written 1755.04 h, own date None h, limit 39 h <- justhodl-etf-global-desk
- `13:58:25`     data/etf-holdings-research/migration.json [UNKNOWN] written 1757.45 h, own date None h, limit 39 h <- justhodl-etf-constituents,justhodl-flow-lookthrough
- `13:58:25`     data/provider-flow-research/migration.json [UNKNOWN] written 1759.01 h, own date None h, limit 39 h <- justhodl-capital-flow-radar,justhodl-etf-fund-flows
- `13:58:25`     data/cycle-clock-history.json [UNKNOWN] written 1766.41 h, own date None h, limit 39 h <- justhodl-cycle-clock
- `13:58:25`     data/impact/etf-holdings-index.json [SOURCE_STALE] written 1766.71 h, own date 1766.71 h, limit 39 h <- justhodl-flow-lookthrough
- `13:58:25`     data/etf-flow-hist/_index.json [SOURCE_STALE] written 1767.61 h, own date 1767.62 h, limit 39 h <- justhodl-etf-global-desk
- `13:58:25`     data/tail-risk-history.json [UNKNOWN] written 1768.36 h, own date None h, limit 39 h <- justhodl-tail-risk
- `13:58:25`     data/retail-alert-state.json [UNKNOWN] written 1770.76 h, own date None h, limit 39 h <- justhodl-retail-sentiment
- `13:58:25` report as it would be published: 1,069,786 B, fields ['coverage', 'declared_absent_never_seen', 'elapsed_s', 'full_expected_coverage', 'generated_at', 'invalid_or_empty', 'manifest_rules', 'missing', 'n_alerts_raised', 'n_alerts_suppressed', 'n_fresh', 'n_invalid_or_empty', 'n_keys_tracked', 'n_missing', 'n_source_stale', 'n_stale', 'n_unknown', 'notifications_suppressed', 'publication', 'results', 'schema_version', 'semantics', 'sns_sent', 'source_stale', 'source_stale_top_50', 'stale', 'stale_top_50', 'status', 'summary_limits', 'telegram_sent', 'thresholds', 'unknown', 'version']
- `13:58:25` ✅ dry run complete: nothing written, nothing sent

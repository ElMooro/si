# ops 7203 - dry run: freshness monitor 3.1.0 with the engine directory 1.1.0 (nothing written, nothing sent)

**Status:** success  
**Duration:** 354.1s  
**Finished:** 2026-12-03T14:05:07+00:00  

## Data

| c_findings | c_fresh | c_seconds | directory_build_s | documents_bucket_list_lacks | e_findings | e_fresh | e_seconds | engine_list_in_bucket_written | findings_with_live_schedule | scheduler_with_expression | scheduler_without_expression |
|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 46.2 |  |  |  |  |  |  | 390 | 0 |
|  |  |  |  | 117 |  |  |  | 2026-10-17T03:42:17 |  |  |  |
| 391 | 1033 | 150 |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  | 394 | 1072 | 157 |  |  |  |  |
|  |  |  |  |  |  |  |  |  | 140 |  |  |

## Log
## A. the engine directory as 1.1.0 would write it (built in memory)

- `13:59:59` built in 46.2 s: version 1.1.0, 943 engines, 804 scheduled, 614,571 B
- `13:59:59` enabled entries: {"events with expression": 479, "scheduler with expression": 390} | Scheduler time zones: {"UTC": 384, "America/New_York": 6}
- `13:59:59` this morning's real report: 2026-12-03T07:59:17.863584+00:00 | {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}
## B. the engine list the monitor reads in the bucket (data/engine-manifest.json) beside the repository's

- `14:00:00` in the bucket: written 2026-10-17T03:42:17, 3,169,891 B | generated 2026-10-17T03:42:15, schema engine-manifest.v3, 927 engines, 1457 documents
- `14:00:00` in the repository: 3,360,145 B | generated 2026-12-03T04:56:26, schema engine-manifest.v3, 945 engines, 1564 documents
- `14:00:00` documents only the repository's list knows: 117 | only the bucket's: 10
- `14:00:00`     e.g. credit/cbe-track.json, data/13f-book.json, data/13f-etf-classes-learned.json, data/13f-security-master.json, data/13f-tickers.json, data/ark-holdings-base.json, data/campaign-scan.json, data/canary-record.json, data/capital-inflows-countries.json, data/capitulation-desk.json, data/cds-desk-tape.json, data/ciss-dollar-shortage.json, data/ciss-sovereign-history.json, data/ciss-sovereign-world.json, data/ciss-sovereign.json, data/cot-desk.json, data/country-risk-premiums.json, data/credit-before-equity-bonds.json, data/credit-before-equity-evidence.json, data/credit-before-equity-funds.json, data/credit-before-equity-history.json, data/dark-pool-weekly.json, data/dollar-desk.json, data/equity-risk-premium.json, data/etf-universe.json, data/fmp-ratios.json, data/fund-owners.json, data/global-markets-desk.json, data/industry-benchmarks.json, data/institutions.json
## C. the monitor on the 1.1.0 directory with the bucket's engine list as it is

- `14:02:30`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_140000
- `14:02:30`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `14:02:30`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1455
- `14:02:30`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `14:02:30`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1033  invalid/empty=0  source_stale=248  missing=34
- `14:02:30`   monitor: [freshness-monitor] findings=391 with_live_schedule=140 new=1 cleared=74 unverified=159 compared=True
- `14:02:30`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `14:02:30` ran 150 s (limit 300 s), runner memory high-water 261 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 550, \"fresh\": 1033, \"alerts\": 1, \"suppressed\": 549, \"elapsed_s\": 149.95, \"artifact_size_bytes\": 1068644, \"output_key\": \"data
- `14:02:30` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121610, "data/_freshness-monitor.json": 1068644}
- `14:02:30` states: {"FRESH": 1033, "UNKNOWN": 268, "SOURCE_STALE": 248, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 1
- `14:02:30` changed state against this morning: {"SOURCE_STALE->FRESH": 54, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `14:02:30` fresh this morning, not fresh now (0): 
- `14:02:30` limit each document is held to: {"39 h (flat)": 1480, "121-260 h": 55, "40-120 h": 30, "over 260 h": 18}
- `14:02:30` rows naming their engine: 1289 of 1583
- `14:02:30`     data/global-flow-map-funds.json: FRESH / None | written 14.34 h, own date 14.38 h, limit 39 h | validated True | engine None
- `14:02:30`     data/global-flow-map-history.json: FRESH / None | written 14.34 h, own date 14.38 h, limit 39 h | validated True | engine None
- `14:02:30`     data/global-flow-map.json: FRESH / None | written 14.34 h, own date 14.38 h, limit 39 h | validated True | engine None
- `14:02:30`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2578.08 h, own date 2578.08 h, limit 39 h | validated True | engine justhodl-industry-case
- `14:02:30`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.7 h, own date 10.7 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `14:02:30`     data/strength.json: FRESH / None | written 10.35 h, own date 10.36 h, limit 39 h | validated True | engine None
- `14:02:30`     data/ciss-stress.json: FRESH / None | written 6.77 h, own date 6.78 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `14:02:30`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.11 h, own date 62.15 h, limit 39 h | validated True | engine None
- `14:02:30`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.72 h, own date 62.72 h, limit 39 h | validated True | engine None
- `14:02:30`     data/warroom-weights.json: FRESH / None | written 54.85 h, own date 54.85 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `14:02:30`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.34 h, own date 1648.14 h, limit 39 h | validated True | engine justhodl-share-flows
- `14:02:30`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.28 h, own date 2049.28 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `14:02:30`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.31 h, own date 1144.33 h, limit 39 h | validated True | engine justhodl-dark-pool
- `14:02:30` not valid / empty now (0): []
- `14:02:30` FINDINGS (missing, unreadable, dated or written too long ago): 391 | unverified only: 159
- `14:02:30` documents still held to a hand-set limit under 39 h: 0: 
- `14:02:30` NOTICE THAT WOULD GO OUT - subject: Freshness: 1 new, 391 open, 74 cleared
- `14:02:30`     | 🕰️ *FRESHNESS MONITOR* — 1 newly overdue since the last run, 74 cleared
- `14:02:30`     | Open in all: 391 of 1583 tracked documents (140 of them written by an engine with a live schedule). 159 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `14:02:30`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `14:02:30`     |      written 40 h ago (limit 39 h)
- `14:02:30`     | 
- `14:02:30`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `14:02:30`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:02:30`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:02:30`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:02:30`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/compound-history.json` [UNKNOWN] <- justhodl-compound-aggregator
- `14:02:30`     |      written 65 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/fundgraph/symdir2.json` [SOURCE_STALE] <- justhodl-fundamental-graphs
- `14:02:30`     |      its own date is 77 h old; written 77 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json` [UNKNOWN] <- justhodl-repo
- `14:02:30`     |      written 80 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:02:30`     |      written 80 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:02:30`     |      written 80 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:02:30`     |      written 80 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/best-setups.json` [SOURCE_STALE] <- justhodl-best-setups
- `14:02:30`     |      its own date is 86 h old; written 14 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/history/rebalance-eventstudy.json` [UNKNOWN] <- justhodl-rebalance-radar
- `14:02:30`     |      written 87 h ago (limit 39 h)
- `14:02:30`     | 🟡 `data/katlin-backtest.json` [SOURCE_STALE] <- justhodl-katlin
- `14:02:30`     |      its own date is 100 h old; written 100 h ago (limit 39 h)
- `14:02:30`     | 
- `14:02:30`     | _+378 more, see data/_freshness-monitor.json_
- `14:02:30` alert history as it would be kept: 1720 entries, _standing set
## E. the monitor on the 1.1.0 directory with the repository's engine list (what tomorrow's run sees once that list is refreshed)

- `14:05:07`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_140230
- `14:05:07`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `14:05:07`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1533
- `14:05:07`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `14:05:07`   monitor: [freshness-monitor] tracked=1628  stale=1  fresh=1072  invalid/empty=0  source_stale=249  missing=34
- `14:05:07`   monitor: [freshness-monitor] findings=394 with_live_schedule=153 new=7 cleared=77 unverified=162 compared=True
- `14:05:07`   monitor: [freshness-monitor] done tracked=1628 mode=normal
- `14:05:07` ran 157 s (limit 300 s), runner memory high-water 278 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1628, \"stale\": 556, \"fresh\": 1072, \"alerts\": 7, \"suppressed\": 549, \"elapsed_s\": 156.72, \"artifact_size_bytes\": 1090920, \"output_key\": \"data
- `14:05:07` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 92247, "data/_freshness-alert-history.json": 122040, "data/_freshness-monitor.json": 1090920}
- `14:05:07` states: {"FRESH": 1072, "UNKNOWN": 272, "SOURCE_STALE": 249, "MISSING": 34, "STALE": 1} | status DEGRADED | tracked 1628 | notice raised 7
- `14:05:07` changed state against this morning: {"SOURCE_STALE->FRESH": 55, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "SOURCE_STALE->STALE": 1, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `14:05:07` fresh this morning, not fresh now (0): 
- `14:05:07` limit each document is held to: {"39 h (flat)": 1524, "121-260 h": 55, "40-120 h": 30, "over 260 h": 19}
- `14:05:07` rows naming their engine: 1368 of 1628
- `14:05:07`     data/global-flow-map-funds.json: FRESH / None | written 14.39 h, own date 14.42 h, limit 39 h | validated True | engine None
- `14:05:07`     data/global-flow-map-history.json: FRESH / None | written 14.39 h, own date 14.42 h, limit 39 h | validated True | engine None
- `14:05:07`     data/global-flow-map.json: FRESH / None | written 14.39 h, own date 14.42 h, limit 39 h | validated True | engine None
- `14:05:07`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2578.12 h, own date 2578.12 h, limit 39 h | validated True | engine justhodl-industry-case
- `14:05:07`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.74 h, own date 10.74 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `14:05:07`     data/strength.json: FRESH / None | written 10.39 h, own date 10.4 h, limit 39 h | validated True | engine justhodl-strength
- `14:05:07`     data/ciss-stress.json: FRESH / None | written 6.81 h, own date 6.82 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `14:05:07`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.15 h, own date 62.19 h, limit 39 h | validated True | engine justhodl-fund-owners
- `14:05:07`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.76 h, own date 62.76 h, limit 39 h | validated True | engine justhodl-damodaran
- `14:05:07`     data/warroom-weights.json: FRESH / None | written 54.89 h, own date 54.89 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `14:05:07`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.38 h, own date 1648.18 h, limit 39 h | validated True | engine justhodl-share-flows
- `14:05:07`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.32 h, own date 2049.32 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `14:05:07`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.35 h, own date 1144.37 h, limit 39 h | validated True | engine justhodl-dark-pool
- `14:05:07` not valid / empty now (0): []
- `14:05:07` FINDINGS (missing, unreadable, dated or written too long ago): 394 | unverified only: 162
- `14:05:07` documents still held to a hand-set limit under 39 h: 0: 
- `14:05:07` NOTICE THAT WOULD GO OUT - subject: Freshness: 7 new, 394 open, 77 cleared
- `14:05:07`     | 🕰️ *FRESHNESS MONITOR* — 7 newly overdue since the last run, 77 cleared
- `14:05:07`     | Open in all: 394 of 1628 tracked documents (153 of them written by an engine with a live schedule). 162 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `14:05:07`     | 🔴 `data/warm/worldbank-full/_state/inflight.json` [UNKNOWN] <- justhodl-worldbank-full
- `14:05:07`     |      written 881 h ago (limit 39 h)
- `14:05:07`     | 🔴 `credit/cbe-track.json` [SOURCE_STALE] <- justhodl-credit-before-equity
- `14:05:07`     |      its own date is 189 h old; written 189 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/dark-pool-weekly/stocks.json` [SOURCE_STALE] <- justhodl-dark-pool-weekly
- `14:05:07`     |      its own date is 69 h old; written 69 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/warm/cftc/history/markets.json` [SOURCE_STALE] <- justhodl-cftc-full-datasets
- `14:05:07`     |      its own date is 64 h old; written 64 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/fund-owners/funds.json` [SOURCE_STALE] <- justhodl-fund-owners
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/fund-owners/stocks.json` [SOURCE_STALE] <- justhodl-fund-owners
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `14:05:07`     |      written 40 h ago (limit 39 h)
- `14:05:07`     | 
- `14:05:07`     | *Still open (weekly reminder)* - engines with a live schedule first, most recently overdue first:
- `14:05:07`     | 🟡 `data/13f-etf-classes-learned.json` [SOURCE_STALE] <- justhodl-13f-book
- `14:05:07`     |      its own date is 45 h old; written 45 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/fund-owners.json` [SOURCE_STALE] <- justhodl-fund-owners
- `14:05:07`     |      its own date is 62 h old; written 62 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/equity-risk-premium.json` [SOURCE_STALE] <- justhodl-damodaran
- `14:05:07`     |      its own date is 63 h old; written 63 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/compound-history.json` [UNKNOWN] <- justhodl-compound-aggregator
- `14:05:07`     |      written 65 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/fundgraph/symdir2.json` [SOURCE_STALE] <- justhodl-fundamental-graphs
- `14:05:07`     |      its own date is 77 h old; written 77 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json` [UNKNOWN] <- justhodl-repo
- `14:05:07`     |      written 80 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:05:07`     |      written 80 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:05:07`     |      written 80 h ago (limit 39 h)
- `14:05:07`     | 🟡 `data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json` [UNKNOWN] <- justhodl-repo
- `14:05:07`     |      written 80 h ago (limit 39 h)
- `14:05:07`     | 
- `14:05:07`     | _+375 more, see data/_freshness-monitor.json_
- `14:05:07` alert history as it would be kept: 1726 entries, _standing set
## D. open findings whose engine has a live schedule (the ones that should be refreshing)

- `14:05:07` 140 finding(s) with a live schedule; by state {"SOURCE_STALE": 59, "UNKNOWN": 63, "MISSING": 18}
- `14:05:07`     data/readthrough-state.json [UNKNOWN] written 39.87 h, own date None h, limit 39 h <- justhodl-readthrough
- `14:05:07`     data/fabric-events.json [SOURCE_STALE] written 61.87 h, own date 61.88 h, limit 39 h <- justhodl-signal-fabric
- `14:05:07`     data/feature-bus.json [SOURCE_STALE] written 61.87 h, own date 61.88 h, limit 39 h <- justhodl-signal-fabric
- `14:05:07`     data/signal-fabric.json [SOURCE_STALE] written 61.88 h, own date 61.89 h, limit 39 h <- justhodl-signal-fabric
- `14:05:07`     data/compound-history.json [UNKNOWN] written 64.78 h, own date None h, limit 39 h <- justhodl-compound-aggregator
- `14:05:07`     data/fundgraph/symdir2.json [SOURCE_STALE] written 76.65 h, own date 76.65 h, limit 39 h <- justhodl-fundamental-graphs
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json [UNKNOWN] written 79.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json [UNKNOWN] written 79.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json [UNKNOWN] written 79.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json [UNKNOWN] written 79.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/best-setups.json [SOURCE_STALE] written 14.33 h, own date 86.04 h, limit 39 h <- justhodl-best-setups
- `14:05:07`     data/history/rebalance-eventstudy.json [UNKNOWN] written 87.5 h, own date None h, limit 39 h <- justhodl-rebalance-radar
- `14:05:07`     data/katlin-backtest.json [SOURCE_STALE] written 100.41 h, own date 100.41 h, limit 39 h <- justhodl-katlin
- `14:05:07`     data/fortress-backtest.json [SOURCE_STALE] written 100.98 h, own date 100.98 h, limit 57 h <- justhodl-fortress
- `14:05:07`     data/symdir/fred-titles.json [UNKNOWN] written 141.79 h, own date None h, limit 39 h <- justhodl-symdir
- `14:05:07`     sec/company-tickers.json [UNKNOWN] written 207.98 h, own date None h, limit 39 h <- justhodl-deal-scanner
- `14:05:07`     data/config/cryptoquant-spec.json [UNKNOWN] written 208.95 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:05:07`     data/history/alt-px-cm.json [UNKNOWN] written 208.95 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:05:07`     data/history/cryptoquant.json [UNKNOWN] written 208.95 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:05:07`     data/cryptoquant-onchain.json [SOURCE_STALE] written 208.93 h, own date 208.96 h, limit 39 h <- justhodl-cryptoquant
- `14:05:07`     data/cryptoquant-series.json [SOURCE_STALE] written 208.93 h, own date 208.96 h, limit 39 h <- justhodl-cryptoquant
- `14:05:07`     data/warm/imf-full/_state/state.json [SOURCE_STALE] written 74.14 h, own date 242.64 h, limit 183 h <- justhodl-imf-full
- `14:05:07`     data/warm/imf-full/manifest.json [SOURCE_STALE] written 242.64 h, own date 242.64 h, limit 183 h <- justhodl-imf-full
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json [UNKNOWN] written 271.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json [UNKNOWN] written 271.91 h, own date None h, limit 39 h <- justhodl-repo
- `14:05:07`     data/feed-catalog.json [SOURCE_STALE] written 367.04 h, own date 367.04 h, limit 39 h <- justhodl-feed-catalog
- `14:05:07`     data/history/bond-crisis-analogs.json [UNKNOWN] written 406.14 h, own date None h, limit 39 h <- justhodl-bond-desk
- `14:05:07`     data/10kq-filings.json [SOURCE_STALE] written 416.9 h, own date 416.91 h, limit 39 h <- justhodl-sec-10kq
- `14:05:07`     data/china-liquidity-history.json [SOURCE_STALE] written 503.52 h, own date 503.55 h, limit 39 h <- justhodl-china-liquidity
- `14:05:07`     data/china-liquidity.json [SOURCE_STALE] written 503.52 h, own date 503.55 h, limit 39 h <- justhodl-china-liquidity
- `14:05:07`     pboc/afre-flow-cache.json [UNKNOWN] written 503.55 h, own date None h, limit 39 h <- justhodl-china-liquidity
- `14:05:07`     data/signal-genealogy-research/current.json [SOURCE_STALE] written 864.47 h, own date 864.57 h, limit 39 h <- justhodl-signal-genealogy
- `14:05:07`     data/positioning-analog.json [SOURCE_STALE] written 927.38 h, own date 927.38 h, limit 39 h <- justhodl-positioning-analog
- `14:05:07`     data/causality-discoveries.json [SOURCE_STALE] written 1031.55 h, own date 1031.55 h, limit 39 h <- justhodl-causality-scanner
- `14:05:07`     data/dark-pool.json [SOURCE_STALE] written 1144.35 h, own date 1144.37 h, limit 39 h <- justhodl-dark-pool
- `14:05:07`     data/miss-calibrator-proposals.json [SOURCE_STALE] written 1146.31 h, own date 1146.31 h, limit 76 h <- justhodl-miss-calibrator
- `14:05:07`     data/treasury-auctions.json [UNKNOWN] written 1152.89 h, own date None h, limit 39 h <- justhodl-sovereign-fiscal
- `14:05:07`     data/history-index.json [SOURCE_STALE] written 1246.05 h, own date 1246.05 h, limit 39 h <- justhodl-history-snapshotter
- `14:05:07`     analytics/backtest_results.json [SOURCE_STALE] written 1249.72 h, own date 1249.72 h, limit 39 h <- justhodl-research-backtest
- `14:05:07`     data/estimate-revisions.json [SOURCE_STALE] written 1298.03 h, own date 1298.03 h, limit 39 h <- justhodl-estimate-revisions
- `14:05:07`     config/engine-contracts.json [SOURCE_STALE] written 1339.83 h, own date 1339.83 h, limit 39 h <- justhodl-contract-gate
- `14:05:07`     data/position-sizing.json [SOURCE_STALE] written 1550.52 h, own date 1550.52 h, limit 39 h <- justhodl-position-sizer
- `14:05:07`     data/trade-monitor-snapshots.json [SOURCE_STALE] written 1583.72 h, own date 1583.72 h, limit 39 h <- justhodl-trade-ticket-monitor
- `14:05:07`     data/trade-tickets-ai-rationale.json [SOURCE_STALE] written 1585.98 h, own date 1585.98 h, limit 39 h <- justhodl-ticket-ai-rationale
- `14:05:07`     data/catalyst-clusters.json [SOURCE_STALE] written 1607.79 h, own date 1607.79 h, limit 39 h <- justhodl-catalyst-clusters
- `14:05:07`     estimate-revisions/state.json [SOURCE_STALE] written 1610.07 h, own date 1610.07 h, limit 39 h <- justhodl-estimate-revisions
- `14:05:07`     data/share-flows.json [SOURCE_STALE] written 1632.38 h, own date 1648.18 h, limit 39 h <- justhodl-share-flows
- `14:05:07`     data/etf-desk-research/migration.json [UNKNOWN] written 1755.15 h, own date None h, limit 39 h <- justhodl-etf-global-desk
- `14:05:07`     data/etf-holdings-research/migration.json [UNKNOWN] written 1757.57 h, own date None h, limit 39 h <- justhodl-etf-constituents,justhodl-flow-lookthrough
- `14:05:07`     data/provider-flow-research/migration.json [UNKNOWN] written 1759.13 h, own date None h, limit 39 h <- justhodl-capital-flow-radar,justhodl-etf-fund-flows
- `14:05:07`     data/cycle-clock-history.json [UNKNOWN] written 1766.53 h, own date None h, limit 39 h <- justhodl-cycle-clock
- `14:05:07`     data/impact/etf-holdings-index.json [SOURCE_STALE] written 1766.82 h, own date 1766.82 h, limit 39 h <- justhodl-flow-lookthrough
- `14:05:07`     data/etf-flow-hist/_index.json [SOURCE_STALE] written 1767.73 h, own date 1767.73 h, limit 39 h <- justhodl-etf-global-desk
- `14:05:07`     data/tail-risk-history.json [UNKNOWN] written 1768.47 h, own date None h, limit 39 h <- justhodl-tail-risk
- `14:05:07`     data/retail-alert-state.json [UNKNOWN] written 1770.88 h, own date None h, limit 39 h <- justhodl-retail-sentiment
- `14:05:07`     data/retail-alerts.json [SOURCE_STALE] written 1770.88 h, own date 1770.88 h, limit 39 h <- justhodl-retail-sentiment
- `14:05:07`     data/retail-attention-history.json [SOURCE_STALE] written 1770.88 h, own date 1770.88 h, limit 39 h <- justhodl-retail-sentiment
- `14:05:07`     data/capitulation-history.json [SOURCE_STALE] written 1774.28 h, own date 1774.28 h, limit 39 h <- justhodl-capitulation
- `14:05:07`     data/vol-surface-history.json [UNKNOWN] written 1776.56 h, own date None h, limit 39 h <- justhodl-vol-surface
- `14:05:07`     data/gsi-dim-history.json [UNKNOWN] written 1782.47 h, own date None h, limit 39 h <- justhodl-global-stress
- `14:05:07`     data/jsi-overlay-history.json [SOURCE_STALE] written 1784.48 h, own date 1784.48 h, limit 39 h <- justhodl-stress-index
- `14:05:07`     data/13f-price-anchors.json [UNKNOWN] written 1790.9 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:05:07`     data/13f-cusip-map.json [UNKNOWN] written 1790.91 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:05:07`     data/13f-state/first-seen.json [UNKNOWN] written 1790.94 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:05:07`     data/market-extremes-history.json [SOURCE_STALE] written 1791.05 h, own date 1791.05 h, limit 39 h <- justhodl-market-extremes
- `14:05:07`     data/vrp-history.json [SOURCE_STALE] written 1791.56 h, own date 1791.56 h, limit 39 h <- justhodl-vrp
- `14:05:07`     data/risk-regime-state.json [SOURCE_STALE] written 1792.8 h, own date 1792.8 h, limit 39 h <- justhodl-risk-regime
- `14:05:07`     data/flow-desk-research/migration.json [UNKNOWN] written 1793.23 h, own date None h, limit 66 h <- justhodl-global-flow-desk
- `14:05:07`     data/etf-research/migration.json [UNKNOWN] written 1794.29 h, own date None h, limit 39 h <- justhodl-etf-true-flows
- `14:05:07`     data/official-research/migration.json [UNKNOWN] written 1795.64 h, own date None h, limit 39 h <- justhodl-official-pulse
- `14:05:07`     data/tic-view/migration.json [UNKNOWN] written 1796.4 h, own date None h, limit 39 h <- justhodl-tic-flows
- `14:05:07`     data/foreign-research/migration.json [UNKNOWN] written 1796.41 h, own date None h, limit 39 h <- justhodl-foreign-flows
- `14:05:07`     data/capital-flow-history.json [SOURCE_STALE] written 1797.53 h, own date 1797.53 h, limit 39 h <- justhodl-capital-flow
- `14:05:07`     data/tic-research/migration.json [UNKNOWN] written 1797.63 h, own date None h, limit 39 h <- justhodl-capital-inflows
- `14:05:07`     data/etf-shares-history.json [UNKNOWN] written 1798.3 h, own date None h, limit 39 h <- justhodl-etf-true-flows
- `14:05:07` report as it would be published: 1,090,920 B, fields ['coverage', 'declared_absent_never_seen', 'elapsed_s', 'full_expected_coverage', 'generated_at', 'invalid_or_empty', 'manifest_rules', 'missing', 'n_alerts_raised', 'n_alerts_suppressed', 'n_fresh', 'n_invalid_or_empty', 'n_keys_tracked', 'n_missing', 'n_source_stale', 'n_stale', 'n_unknown', 'notifications_suppressed', 'publication', 'results', 'schema_version', 'semantics', 'sns_sent', 'source_stale', 'source_stale_top_50', 'stale', 'stale_top_50', 'status', 'summary_limits', 'telegram_sent', 'thresholds', 'unknown', 'version']
- `14:05:07` ✅ dry run complete: nothing written, nothing sent

# ops 7203 - dry run: freshness monitor 3.1.0 with the engine directory 1.1.0 (nothing written, nothing sent)

**Status:** failure  
**Duration:** 560.8s  
**Finished:** 2026-12-03T14:18:23+00:00  

## Data

| c_findings | c_fresh | c_seconds | directory_build_s | documents_bucket_list_lacks | e_findings | e_fresh | e_seconds | engine_list_in_bucket_written | findings_with_live_schedule | scheduler_with_expression | scheduler_without_expression |
|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 70.5 |  |  |  |  |  |  | 390 | 0 |
|  |  |  |  | 117 |  |  |  | 2026-10-17T03:42:17 |  |  |  |
| 391 | 1033 | 240 |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  | 394 | 1072 | 249 |  |  |  |  |
|  |  |  |  |  |  |  |  |  | 140 |  |  |

## Log
## A. the engine directory as 1.1.0 would write it (built in memory)

- `14:10:12` built in 70.5 s: version 1.1.0, 943 engines, 804 scheduled, 614,571 B
- `14:10:12` enabled entries: {"events with expression": 479, "scheduler with expression": 390} | Scheduler time zones: {"UTC": 384, "America/New_York": 6}
- `14:10:13` this morning's real report: 2026-12-03T07:59:17.863584+00:00 | {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}
## B. the engine list the monitor reads in the bucket (data/engine-manifest.json) beside the repository's

- `14:10:13` in the bucket: written 2026-10-17T03:42:17, 3,169,891 B | generated 2026-10-17T03:42:15, schema engine-manifest.v3, 927 engines, 1457 documents
- `14:10:13` in the repository: 3,360,145 B | generated 2026-12-03T04:56:26, schema engine-manifest.v3, 945 engines, 1564 documents
- `14:10:13` documents only the repository's list knows: 117 | only the bucket's: 10
- `14:10:13`     e.g. credit/cbe-track.json, data/13f-book.json, data/13f-etf-classes-learned.json, data/13f-security-master.json, data/13f-tickers.json, data/ark-holdings-base.json, data/campaign-scan.json, data/canary-record.json, data/capital-inflows-countries.json, data/capitulation-desk.json, data/cds-desk-tape.json, data/ciss-dollar-shortage.json, data/ciss-sovereign-history.json, data/ciss-sovereign-world.json, data/ciss-sovereign.json, data/cot-desk.json, data/country-risk-premiums.json, data/credit-before-equity-bonds.json, data/credit-before-equity-evidence.json, data/credit-before-equity-funds.json, data/credit-before-equity-history.json, data/dark-pool-weekly.json, data/dollar-desk.json, data/equity-risk-premium.json, data/etf-universe.json, data/fmp-ratios.json, data/fund-owners.json, data/global-markets-desk.json, data/industry-benchmarks.json, data/institutions.json
## C. the monitor on the 1.1.0 directory with the bucket's engine list as it is

- `14:14:13`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_141013
- `14:14:13`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `14:14:13`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1455
- `14:14:13`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `14:14:13`   monitor: [freshness-monitor] tracked=1583  stale=0  fresh=1033  invalid/empty=0  source_stale=248  missing=34
- `14:14:13`   monitor: [freshness-monitor] findings=391 with_live_schedule=140 new=1 cleared=74 unverified=159 compared=True
- `14:14:13`   monitor: [freshness-monitor] engines_asked=94 failing_or_idle=19
- `14:14:13`   monitor: [freshness-monitor] done tracked=1583 mode=normal
- `14:14:13` ran 240 s (limit 300 s), runner memory high-water 292 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1583, \"stale\": 550, \"fresh\": 1033, \"alerts\": 1, \"suppressed\": 549, \"elapsed_s\": 239.56, \"artifact_size_bytes\": 1068544, \"output_key\": \"data
- `14:14:13` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 86152, "data/_freshness-alert-history.json": 121611, "data/_freshness-monitor.json": 1068544}
- `14:14:13` states: {"FRESH": 1033, "UNKNOWN": 268, "SOURCE_STALE": 248, "MISSING": 34} | status DEGRADED | tracked 1583 | notice raised 1
- `14:14:13` changed state against this morning: {"SOURCE_STALE->FRESH": 54, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `14:14:13` fresh this morning, not fresh now (0): 
- `14:14:13` limit each document is held to: {"39 h (flat)": 1480, "121-260 h": 55, "40-120 h": 30, "over 260 h": 18}
- `14:14:13` rows naming their engine: 1289 of 1583
- `14:14:13`     data/global-flow-map-funds.json: FRESH / None | written 14.52 h, own date 14.56 h, limit 39 h | validated True | engine None
- `14:14:13`     data/global-flow-map-history.json: FRESH / None | written 14.52 h, own date 14.56 h, limit 39 h | validated True | engine None
- `14:14:13`     data/global-flow-map.json: FRESH / None | written 14.52 h, own date 14.56 h, limit 39 h | validated True | engine None
- `14:14:13`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2578.26 h, own date 2578.26 h, limit 39 h | validated True | engine justhodl-industry-case
- `14:14:13`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.89 h, own date 10.89 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `14:14:13`     data/strength.json: FRESH / None | written 10.53 h, own date 10.54 h, limit 39 h | validated True | engine None
- `14:14:13`     data/ciss-stress.json: FRESH / None | written 6.94 h, own date 6.95 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `14:14:13`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.29 h, own date 62.32 h, limit 39 h | validated True | engine None
- `14:14:13`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.9 h, own date 62.9 h, limit 39 h | validated True | engine None
- `14:14:13`     data/warroom-weights.json: FRESH / None | written 55.03 h, own date 55.03 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `14:14:13`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.52 h, own date 1648.32 h, limit 39 h | validated True | engine justhodl-share-flows
- `14:14:13`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.45 h, own date 2049.45 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `14:14:13`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.49 h, own date 1144.51 h, limit 39 h | validated True | engine justhodl-dark-pool
- `14:14:13` not valid / empty now (0): []
- `14:14:13` FINDINGS (missing, unreadable, dated or written too long ago): 391 | unverified only: 159
- `14:14:13` documents still held to a hand-set limit under 39 h: 0: 
- `14:14:13` NOTICE THAT WOULD GO OUT - subject: Freshness: 1 new, 391 open, 74 cleared
- `14:14:13`     | 🕰️ *FRESHNESS MONITOR* — 1 newly overdue since the last run, 74 cleared
- `14:14:13`     | Open in all: 391 of 1583 tracked documents (140 of them written by an engine with a live schedule). 159 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `14:14:13`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `14:14:13`     |      written 40 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:14:13`     | 
- `14:14:13`     | *Still open (weekly reminder)* - failing engines first, then the most recently overdue:
- `14:14:13`     | 🔴 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:14:13`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:14:13`     | 🔴 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:14:13`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:14:13`     | 🔴 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:14:13`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:14:13`     | 🔴 `data/cryptoquant-onchain.json` [SOURCE_STALE] <- justhodl-cryptoquant
- `14:14:13`     |      its own date is 209 h old; written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:14:13`     | 🔴 `data/cryptoquant-series.json` [SOURCE_STALE] <- justhodl-cryptoquant
- `14:14:13`     |      its own date is 209 h old; written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:14:13`     | 🔴 `data/config/cryptoquant-spec.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:14:13`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:14:13`     | 🔴 `data/history/alt-px-cm.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:14:13`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:14:13`     | 🔴 `data/history/cryptoquant.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:14:13`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:14:13`     | 🔴 `data/warm/imf-full/_state/state.json` [SOURCE_STALE] <- justhodl-imf-full
- `14:14:13`     |      its own date is 243 h old; written 74 h ago (limit 183 h); its engine has not run in 3 days
- `14:14:13`     | 🔴 `data/warm/imf-full/manifest.json` [SOURCE_STALE] <- justhodl-imf-full
- `14:14:13`     |      its own date is 243 h old; written 243 h ago (limit 183 h); its engine has not run in 3 days
- `14:14:13`     | 🔴 `data/feed-catalog.json` [SOURCE_STALE] <- justhodl-feed-catalog
- `14:14:13`     |      its own date is 367 h old; written 367 h ago (limit 39 h); its engine FAILED every run (17 of 17 in 3 days)
- `14:14:13`     | 🔴 `data/signal-genealogy-research/current.json` [SOURCE_STALE] <- justhodl-signal-genealogy
- `14:14:13`     |      its own date is 865 h old; written 865 h ago (limit 39 h); its engine FAILED every run (18 of 18 in 3 days)
- `14:14:13`     | 
- `14:14:13`     | _+378 more, see data/_freshness-monitor.json_
- `14:14:13` alert history as it would be kept: 1720 entries, _standing set
## E. the monitor on the 1.1.0 directory with the repository's engine list (what tomorrow's run sees once that list is refreshed)

- `14:18:22`   monitor: [freshness-monitor] v3.1.0 run_id=20261203_141413
- `14:18:22`   monitor: [freshness-monitor] 1 rule(s) in manifest
- `14:18:22`   monitor: [freshness-monitor] schedules=804 documents_with_writer=1533
- `14:18:22`   monitor: [freshness-monitor] enumerated=1243 truncated=False
- `14:18:22`   monitor: [freshness-monitor] tracked=1628  stale=1  fresh=1072  invalid/empty=0  source_stale=249  missing=34
- `14:18:22`   monitor: [freshness-monitor] findings=394 with_live_schedule=153 new=7 cleared=77 unverified=162 compared=True
- `14:18:22`   monitor: [freshness-monitor] engines_asked=102 failing_or_idle=18
- `14:18:22`   monitor: [freshness-monitor] done tracked=1628 mode=normal
- `14:18:22` ran 249 s (limit 300 s), runner memory high-water 292 MB | returned {"statusCode": 200, "body": "{\"schema_version\": \"fleet-freshness-monitor.v3\", \"status\": \"DEGRADED\", \"reason_code\": null, \"n_tracked\": 1628, \"stale\": 556, \"fresh\": 1072, \"alerts\": 7, \"suppressed\": 549, \"elapsed_s\": 249.14, \"artifact_size_bytes\": 1090771, \"output_key\": \"data
- `14:18:22` writes caught (not stored): {"data/_freshness-manifest.json": 6139, "data/_freshness-seen-keys.json": 92247, "data/_freshness-alert-history.json": 122040, "data/_freshness-monitor.json": 1090771}
- `14:18:22` states: {"FRESH": 1072, "UNKNOWN": 272, "SOURCE_STALE": 249, "MISSING": 34, "STALE": 1} | status DEGRADED | tracked 1628 | notice raised 7
- `14:18:22` changed state against this morning: {"SOURCE_STALE->FRESH": 55, "UNKNOWN->FRESH": 40, "INVALID->FRESH": 4, "UNKNOWN->SOURCE_STALE": 2, "SOURCE_STALE->STALE": 1, "SOURCE_STALE->UNKNOWN": 1, "INVALID->SOURCE_STALE": 1}
- `14:18:22` fresh this morning, not fresh now (0): 
- `14:18:22` limit each document is held to: {"39 h (flat)": 1524, "121-260 h": 55, "40-120 h": 30, "over 260 h": 19}
- `14:18:22` rows naming their engine: 1368 of 1628
- `14:18:22`     data/global-flow-map-funds.json: FRESH / None | written 14.59 h, own date 14.62 h, limit 39 h | validated True | engine None
- `14:18:22`     data/global-flow-map-history.json: FRESH / None | written 14.59 h, own date 14.62 h, limit 39 h | validated True | engine None
- `14:18:22`     data/global-flow-map.json: FRESH / None | written 14.59 h, own date 14.62 h, limit 39 h | validated True | engine None
- `14:18:22`     data/industry-case.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2578.33 h, own date 2578.33 h, limit 39 h | validated True | engine justhodl-industry-case
- `14:18:22`     data/warm/worldbank-full/_state/state.json: FRESH / None | written 10.96 h, own date 10.96 h, limit 39 h | validated True | engine justhodl-worldbank-full
- `14:18:22`     data/strength.json: FRESH / None | written 10.6 h, own date 10.61 h, limit 39 h | validated True | engine justhodl-strength
- `14:18:22`     data/ciss-stress.json: FRESH / None | written 7.01 h, own date 7.02 h, limit 39 h | validated True | engine justhodl-ciss-stress
- `14:18:22`     data/fund-owners.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.35 h, own date 62.39 h, limit 39 h | validated True | engine justhodl-fund-owners
- `14:18:22`     data/equity-risk-premium.json: SOURCE_STALE / SOURCE_TIME_STALE | written 62.96 h, own date 62.96 h, limit 39 h | validated True | engine justhodl-damodaran
- `14:18:22`     data/warroom-weights.json: FRESH / None | written 55.1 h, own date 55.1 h, limit 759 h | validated True | engine justhodl-warroom-weights
- `14:18:22`     data/share-flows.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1632.59 h, own date 1648.39 h, limit 39 h | validated True | engine justhodl-share-flows
- `14:18:22`     data/crypto-funding.json: SOURCE_STALE / SOURCE_TIME_STALE | written 2049.52 h, own date 2049.52 h, limit 39 h | validated True | engine justhodl-crypto-funding
- `14:18:22`     data/dark-pool.json: SOURCE_STALE / SOURCE_TIME_STALE | written 1144.55 h, own date 1144.57 h, limit 39 h | validated True | engine justhodl-dark-pool
- `14:18:22` not valid / empty now (0): []
- `14:18:22` FINDINGS (missing, unreadable, dated or written too long ago): 394 | unverified only: 162
- `14:18:22` documents still held to a hand-set limit under 39 h: 0: 
- `14:18:22` NOTICE THAT WOULD GO OUT - subject: Freshness: 7 new, 394 open, 77 cleared
- `14:18:22`     | 🕰️ *FRESHNESS MONITOR* — 7 newly overdue since the last run, 77 cleared
- `14:18:22`     | Open in all: 394 of 1628 tracked documents (153 of them written by an engine with a live schedule). 162 more carry no date of their own or were too large to read whole; they are not counted as overdue.
- `14:18:22`     | 🔴 `data/warm/worldbank-full/_state/inflight.json` [UNKNOWN] <- justhodl-worldbank-full
- `14:18:22`     |      written 881 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🔴 `credit/cbe-track.json` [SOURCE_STALE] <- justhodl-credit-before-equity
- `14:18:22`     |      its own date is 189 h old; written 189 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🟡 `data/dark-pool-weekly/stocks.json` [SOURCE_STALE] <- justhodl-dark-pool-weekly
- `14:18:22`     |      its own date is 69 h old; written 69 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🟡 `data/warm/cftc/history/markets.json` [SOURCE_STALE] <- justhodl-cftc-full-datasets
- `14:18:22`     |      its own date is 65 h old; written 65 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🟡 `data/fund-owners/funds.json` [SOURCE_STALE] <- justhodl-fund-owners
- `14:18:22`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🟡 `data/fund-owners/stocks.json` [SOURCE_STALE] <- justhodl-fund-owners
- `14:18:22`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 🟡 `data/readthrough-state.json` [UNKNOWN] <- justhodl-readthrough
- `14:18:22`     |      written 40 h ago (limit 39 h); its engine ran without error - the document was not rewritten
- `14:18:22`     | 
- `14:18:22`     | *Still open (weekly reminder)* - failing engines first, then the most recently overdue:
- `14:18:22`     | 🔴 `data/fabric-events.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:18:22`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:18:22`     | 🔴 `data/feature-bus.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:18:22`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:18:22`     | 🔴 `data/signal-fabric.json` [SOURCE_STALE] <- justhodl-signal-fabric
- `14:18:22`     |      its own date is 62 h old; written 62 h ago (limit 39 h); its engine failed 9 of 10 runs in 3 days
- `14:18:22`     | 🔴 `data/cryptoquant-onchain.json` [SOURCE_STALE] <- justhodl-cryptoquant
- `14:18:22`     |      its own date is 209 h old; written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:18:22`     | 🔴 `data/cryptoquant-series.json` [SOURCE_STALE] <- justhodl-cryptoquant
- `14:18:22`     |      its own date is 209 h old; written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:18:22`     | 🔴 `data/config/cryptoquant-spec.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:18:22`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:18:22`     | 🔴 `data/history/alt-px-cm.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:18:22`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:18:22`     | 🔴 `data/history/cryptoquant.json` [UNKNOWN] <- justhodl-cryptoquant
- `14:18:22`     |      written 209 h ago (limit 39 h); its engine FAILED every run (9 of 9 in 3 days)
- `14:18:22`     | 🔴 `data/warm/imf-full/_state/state.json` [SOURCE_STALE] <- justhodl-imf-full
- `14:18:22`     |      its own date is 243 h old; written 74 h ago (limit 183 h); its engine has not run in 3 days
- `14:18:22`     | 🔴 `data/warm/imf-full/manifest.json` [SOURCE_STALE] <- justhodl-imf-full
- `14:18:22`     |      its own date is 243 h old; written 243 h ago (limit 183 h); its engine has not run in 3 days
- `14:18:22`     | 🔴 `data/feed-catalog.json` [SOURCE_STALE] <- justhodl-feed-catalog
- `14:18:22`     |      its own date is 367 h old; written 367 h ago (limit 39 h); its engine FAILED every run (18 of 18 in 3 days)
- `14:18:22`     | 🔴 `data/signal-genealogy-research/current.json` [SOURCE_STALE] <- justhodl-signal-genealogy
- `14:18:22`     |      its own date is 865 h old; written 865 h ago (limit 39 h); its engine FAILED every run (18 of 18 in 3 days)
- `14:18:22`     | 
- `14:18:22`     | _+375 more, see data/_freshness-monitor.json_
- `14:18:22` alert history as it would be kept: 1726 entries, _standing set
## D. open findings whose engine has a live schedule (the ones that should be refreshing)

- `14:18:23` 140 finding(s) with a live schedule; by state {"SOURCE_STALE": 59, "UNKNOWN": 63, "MISSING": 18}
- `14:18:23`     data/readthrough-state.json [UNKNOWN] written 40.08 h, own date None h, limit 39 h <- justhodl-readthrough
- `14:18:23`     data/fabric-events.json [SOURCE_STALE] written 62.07 h, own date 62.08 h, limit 39 h <- justhodl-signal-fabric
- `14:18:23`     data/feature-bus.json [SOURCE_STALE] written 62.07 h, own date 62.08 h, limit 39 h <- justhodl-signal-fabric
- `14:18:23`     data/signal-fabric.json [SOURCE_STALE] written 62.09 h, own date 62.1 h, limit 39 h <- justhodl-signal-fabric
- `14:18:23`     data/compound-history.json [UNKNOWN] written 64.98 h, own date None h, limit 39 h <- justhodl-compound-aggregator
- `14:18:23`     data/fundgraph/symdir2.json [SOURCE_STALE] written 76.86 h, own date 76.87 h, limit 39 h <- justhodl-fundamental-graphs
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json [UNKNOWN] written 80.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json [UNKNOWN] written 80.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json [UNKNOWN] written 80.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json [UNKNOWN] written 80.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/best-setups.json [SOURCE_STALE] written 14.52 h, own date 86.24 h, limit 39 h <- justhodl-best-setups
- `14:18:23`     data/history/rebalance-eventstudy.json [UNKNOWN] written 87.71 h, own date None h, limit 39 h <- justhodl-rebalance-radar
- `14:18:23`     data/katlin-backtest.json [SOURCE_STALE] written 100.62 h, own date 100.62 h, limit 39 h <- justhodl-katlin
- `14:18:23`     data/fortress-backtest.json [SOURCE_STALE] written 101.19 h, own date 101.19 h, limit 57 h <- justhodl-fortress
- `14:18:23`     data/symdir/fred-titles.json [UNKNOWN] written 142.01 h, own date None h, limit 39 h <- justhodl-symdir
- `14:18:23`     sec/company-tickers.json [UNKNOWN] written 208.2 h, own date None h, limit 39 h <- justhodl-deal-scanner
- `14:18:23`     data/cryptoquant-onchain.json [SOURCE_STALE] written 209.13 h, own date 209.16 h, limit 39 h <- justhodl-cryptoquant
- `14:18:23`     data/cryptoquant-series.json [SOURCE_STALE] written 209.13 h, own date 209.16 h, limit 39 h <- justhodl-cryptoquant
- `14:18:23`     data/config/cryptoquant-spec.json [UNKNOWN] written 209.17 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:18:23`     data/history/alt-px-cm.json [UNKNOWN] written 209.17 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:18:23`     data/history/cryptoquant.json [UNKNOWN] written 209.17 h, own date None h, limit 39 h <- justhodl-cryptoquant
- `14:18:23`     data/warm/imf-full/_state/state.json [SOURCE_STALE] written 74.35 h, own date 242.85 h, limit 183 h <- justhodl-imf-full
- `14:18:23`     data/warm/imf-full/manifest.json [SOURCE_STALE] written 242.85 h, own date 242.85 h, limit 183 h <- justhodl-imf-full
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json [UNKNOWN] written 272.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json [UNKNOWN] written 272.13 h, own date None h, limit 39 h <- justhodl-repo
- `14:18:23`     data/feed-catalog.json [SOURCE_STALE] written 367.24 h, own date 367.24 h, limit 39 h <- justhodl-feed-catalog
- `14:18:23`     data/history/bond-crisis-analogs.json [UNKNOWN] written 406.35 h, own date None h, limit 39 h <- justhodl-bond-desk
- `14:18:23`     data/10kq-filings.json [SOURCE_STALE] written 417.1 h, own date 417.1 h, limit 39 h <- justhodl-sec-10kq
- `14:18:23`     data/china-liquidity-history.json [SOURCE_STALE] written 503.72 h, own date 503.74 h, limit 39 h <- justhodl-china-liquidity
- `14:18:23`     data/china-liquidity.json [SOURCE_STALE] written 503.72 h, own date 503.74 h, limit 39 h <- justhodl-china-liquidity
- `14:18:23`     pboc/afre-flow-cache.json [UNKNOWN] written 503.76 h, own date None h, limit 39 h <- justhodl-china-liquidity
- `14:18:23`     data/signal-genealogy-research/current.json [SOURCE_STALE] written 864.69 h, own date 864.78 h, limit 39 h <- justhodl-signal-genealogy
- `14:18:23`     data/positioning-analog.json [SOURCE_STALE] written 927.59 h, own date 927.59 h, limit 39 h <- justhodl-positioning-analog
- `14:18:23`     data/causality-discoveries.json [SOURCE_STALE] written 1031.75 h, own date 1031.75 h, limit 39 h <- justhodl-causality-scanner
- `14:18:23`     data/dark-pool.json [SOURCE_STALE] written 1144.55 h, own date 1144.57 h, limit 39 h <- justhodl-dark-pool
- `14:18:23`     data/miss-calibrator-proposals.json [SOURCE_STALE] written 1146.52 h, own date 1146.52 h, limit 76 h <- justhodl-miss-calibrator
- `14:18:23`     data/treasury-auctions.json [UNKNOWN] written 1153.1 h, own date None h, limit 39 h <- justhodl-sovereign-fiscal
- `14:18:23`     data/history-index.json [SOURCE_STALE] written 1246.26 h, own date 1246.26 h, limit 39 h <- justhodl-history-snapshotter
- `14:18:23`     analytics/backtest_results.json [SOURCE_STALE] written 1249.94 h, own date 1249.94 h, limit 39 h <- justhodl-research-backtest
- `14:18:23`     data/estimate-revisions.json [SOURCE_STALE] written 1298.23 h, own date 1298.24 h, limit 39 h <- justhodl-estimate-revisions
- `14:18:23`     config/engine-contracts.json [SOURCE_STALE] written 1340.04 h, own date 1340.04 h, limit 39 h <- justhodl-contract-gate
- `14:18:23`     data/position-sizing.json [SOURCE_STALE] written 1550.73 h, own date 1550.73 h, limit 39 h <- justhodl-position-sizer
- `14:18:23`     data/trade-monitor-snapshots.json [SOURCE_STALE] written 1583.93 h, own date 1583.93 h, limit 39 h <- justhodl-trade-ticket-monitor
- `14:18:23`     data/trade-tickets-ai-rationale.json [SOURCE_STALE] written 1586.19 h, own date 1586.19 h, limit 39 h <- justhodl-ticket-ai-rationale
- `14:18:23`     data/catalyst-clusters.json [SOURCE_STALE] written 1607.99 h, own date 1607.99 h, limit 39 h <- justhodl-catalyst-clusters
- `14:18:23`     estimate-revisions/state.json [SOURCE_STALE] written 1610.28 h, own date 1610.28 h, limit 39 h <- justhodl-estimate-revisions
- `14:18:23`     data/share-flows.json [SOURCE_STALE] written 1632.59 h, own date 1648.39 h, limit 39 h <- justhodl-share-flows
- `14:18:23`     data/etf-desk-research/migration.json [UNKNOWN] written 1755.37 h, own date None h, limit 39 h <- justhodl-etf-global-desk
- `14:18:23`     data/etf-holdings-research/migration.json [UNKNOWN] written 1757.78 h, own date None h, limit 39 h <- justhodl-etf-constituents,justhodl-flow-lookthrough
- `14:18:23`     data/provider-flow-research/migration.json [UNKNOWN] written 1759.34 h, own date None h, limit 39 h <- justhodl-capital-flow-radar,justhodl-etf-fund-flows
- `14:18:23`     data/cycle-clock-history.json [UNKNOWN] written 1766.73 h, own date None h, limit 39 h <- justhodl-cycle-clock
- `14:18:23`     data/impact/etf-holdings-index.json [SOURCE_STALE] written 1767.04 h, own date 1767.04 h, limit 39 h <- justhodl-flow-lookthrough
- `14:18:23`     data/etf-flow-hist/_index.json [SOURCE_STALE] written 1767.94 h, own date 1767.95 h, limit 39 h <- justhodl-etf-global-desk
- `14:18:23`     data/tail-risk-history.json [UNKNOWN] written 1768.68 h, own date None h, limit 39 h <- justhodl-tail-risk
- `14:18:23`     data/retail-alert-state.json [UNKNOWN] written 1771.09 h, own date None h, limit 39 h <- justhodl-retail-sentiment
- `14:18:23`     data/retail-alerts.json [SOURCE_STALE] written 1771.09 h, own date 1771.09 h, limit 39 h <- justhodl-retail-sentiment
- `14:18:23`     data/retail-attention-history.json [SOURCE_STALE] written 1771.09 h, own date 1771.09 h, limit 39 h <- justhodl-retail-sentiment
- `14:18:23`     data/capitulation-history.json [SOURCE_STALE] written 1774.48 h, own date 1774.48 h, limit 39 h <- justhodl-capitulation
- `14:18:23`     data/vol-surface-history.json [UNKNOWN] written 1776.77 h, own date None h, limit 39 h <- justhodl-vol-surface
- `14:18:23`     data/gsi-dim-history.json [UNKNOWN] written 1782.67 h, own date None h, limit 39 h <- justhodl-global-stress
- `14:18:23`     data/jsi-overlay-history.json [SOURCE_STALE] written 1784.69 h, own date 1784.69 h, limit 39 h <- justhodl-stress-index
- `14:18:23`     data/13f-price-anchors.json [UNKNOWN] written 1791.1 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:18:23`     data/13f-cusip-map.json [UNKNOWN] written 1791.11 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:18:23`     data/13f-state/first-seen.json [UNKNOWN] written 1791.15 h, own date None h, limit 39 h <- justhodl-13f-positions
- `14:18:23`     data/market-extremes-history.json [SOURCE_STALE] written 1791.26 h, own date 1791.26 h, limit 39 h <- justhodl-market-extremes
- `14:18:23`     data/vrp-history.json [SOURCE_STALE] written 1791.78 h, own date 1791.78 h, limit 39 h <- justhodl-vrp
- `14:18:23`     data/risk-regime-state.json [SOURCE_STALE] written 1793.01 h, own date 1793.01 h, limit 39 h <- justhodl-risk-regime
- `14:18:23`     data/flow-desk-research/migration.json [UNKNOWN] written 1793.44 h, own date None h, limit 66 h <- justhodl-global-flow-desk
- `14:18:23`     data/etf-research/migration.json [UNKNOWN] written 1794.51 h, own date None h, limit 39 h <- justhodl-etf-true-flows
- `14:18:23`     data/official-research/migration.json [UNKNOWN] written 1795.86 h, own date None h, limit 39 h <- justhodl-official-pulse
- `14:18:23`     data/foreign-research/migration.json [UNKNOWN] written 1796.62 h, own date None h, limit 39 h <- justhodl-foreign-flows
- `14:18:23`     data/tic-view/migration.json [UNKNOWN] written 1796.62 h, own date None h, limit 39 h <- justhodl-tic-flows
- `14:18:23`     data/capital-flow-history.json [SOURCE_STALE] written 1797.73 h, own date 1797.73 h, limit 39 h <- justhodl-capital-flow
- `14:18:23`     data/tic-research/migration.json [UNKNOWN] written 1797.84 h, own date None h, limit 39 h <- justhodl-capital-inflows
- `14:18:23`     data/etf-shares-history.json [UNKNOWN] written 1798.5 h, own date None h, limit 39 h <- justhodl-etf-true-flows
- `14:18:23` report as it would be published: 1,090,771 B, fields ['coverage', 'declared_absent_never_seen', 'elapsed_s', 'full_expected_coverage', 'generated_at', 'invalid_or_empty', 'manifest_rules', 'missing', 'n_alerts_raised', 'n_alerts_suppressed', 'n_fresh', 'n_invalid_or_empty', 'n_keys_tracked', 'n_missing', 'n_source_stale', 'n_stale', 'n_unknown', 'notifications_suppressed', 'publication', 'results', 'schema_version', 'semantics', 'sns_sent', 'source_stale', 'source_stale_top_50', 'stale', 'stale_top_50', 'status', 'summary_limits', 'telegram_sent', 'thresholds', 'unknown', 'version']
- `14:18:23` ✗ E. the monitor on the 1.1.0 directory with the repository's engine list (what tomorrow's run sees once that list is refreshed): 249 s is too close to the 300 s limit

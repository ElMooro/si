# ops 7206 - freshness monitor 3.1.0 and engine directory 1.1.0, live (read-only), 2026-12-03T14:45+00:00

**Status:** success  
**Duration:** 2.6s  
**Finished:** 2026-12-03T14:45:11+00:00  

## Data

| findings | fresh | notice | tracked |
|---|---|---|---|
| 464 | 935 | 648 | 1583 |

## Log
- `14:45:09` the monitor's first own run with the new code is 07:57 UTC 2026-12-04: not yet
## A. the two functions

- `14:45:09` ✅ justhodl-fleet-freshness-monitor: code of 12-03 14:39 UTC, state Active / Successful, limit 600 s, 512 MB | alias live -> version 4 (code of 12-03 14:39 UTC, limit 600 s)
- `14:45:10` ✅ justhodl-engine-registry: code of 12-03 14:38 UTC, state Active / Successful, limit 300 s, 512 MB
## B. the monitor's last runs, from its own log

- `14:45:10`   12-03 14:39:33 [freshness-monitor] v3.1.0 run_id=20261203_143933
- `14:45:10`   12-03 14:39:33 [freshness-monitor] 1 rule(s) in manifest
- `14:45:10`   12-03 14:39:34 [freshness-monitor] schedules=453 documents_with_writer=1533
- `14:45:10`   12-03 14:39:34 [freshness-monitor] enumerated=1243 truncated=False
- `14:45:10`   12-03 14:41:44 [freshness-monitor] tracked=1628  stale=0  fresh=1049  invalid/empty=0  source_stale=273  missing=34
- `14:45:10`   12-03 14:41:44 [freshness-monitor] findings=426 with_live_schedule=96 new=426 cleared=None unverified=153 compared=False
- `14:45:10`   12-03 14:41:44 [freshness-monitor] done tracked=1628 mode=validate_only
- `14:45:10`   12-03 14:41:44 run took 131 s, 259 MB of 512 MB
- `14:45:10` ✅ runs since the deploy say version ['3.1.0']
## C. the report in the bucket

- `14:45:11` written 2026-12-03T07:59:19 | generated_at 2026-12-03T07:59:17 | status DEGRADED | quiet False | notice raised 648, e-mail sent True, telegram sent False | run 115.84 s
- `14:45:11` states: {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5} | tracked 1583 | findings 464 | not fresh but only unverified 184
- `14:45:11` limit each document is held to: {"39 h (flat)": 1535, "40-120 h": 23, "under 39 h": 17, "over 260 h": 7, "121-260 h": 1} | rows naming their engine: 381
- `14:45:11` the report in the bucket is still the one written before the deploy
- `14:45:11`     newest finding: data/warm/worldbank-full/_state/state.json [INVALID] written 4.64 h, own date None h, limit 39 h <- justhodl-worldbank-full
- `14:45:11`     newest finding: data/global-flow-map-funds.json [INVALID] written 8.3 h, own date None h, limit 39 h <- None
- `14:45:11`     newest finding: data/global-flow-map-history.json [INVALID] written 8.3 h, own date None h, limit 39 h <- None
- `14:45:11`     newest finding: data/global-flow-map.json [INVALID] written 8.3 h, own date None h, limit 39 h <- None
- `14:45:11`     newest finding: data/eurodollar-stress.json [SOURCE_STALE] written 10.16 h, own date 10.16 h, limit 4 h <- None
- `14:45:11`     newest finding: data/retail-sentiment.json [SOURCE_STALE] written 12.79 h, own date 12.79 h, limit 3 h <- None
- `14:45:11`     newest finding: data/sector-rotation.json [SOURCE_STALE] written 13.33 h, own date 13.34 h, limit 10 h <- None
- `14:45:11`     newest finding: data/ecb-derived.json [SOURCE_STALE] written 16.41 h, own date 16.46 h, limit 12 h <- None
- `14:45:11`     newest finding: data/apex-fusion.json [SOURCE_STALE] written 19.6 h, own date 19.6 h, limit 8 h <- None
- `14:45:11`     newest finding: data/finviz-news.json [SOURCE_STALE] written 20.96 h, own date 20.96 h, limit 12 h <- None
- `14:45:11`     newest finding: data/report.json [SOURCE_STALE] written 15.23 h, own date 39.23 h, limit 39 h <- None
- `14:45:11`     newest finding: data/13f-etf-classes-learned.json [SOURCE_STALE] written 39.33 h, own date 39.33 h, limit 39 h <- None
- `14:45:11`     newest finding: data/warm/usgov/bea/catalog.json [UNKNOWN] written 41.97 h, own date None h, limit 39 h <- justhodl-usgov-direct
- `14:45:11`     newest finding: data/warm/usgov/bea/parameter-map.json [SOURCE_STALE] written 41.97 h, own date 41.97 h, limit 39 h <- justhodl-usgov-direct
- `14:45:11`     newest finding: data/backlog-coverage-cache.json [UNKNOWN] written 44.44 h, own date None h, limit 39 h <- None
## D. the engine directory

- `14:45:11` written 2026-12-03T05:40:55 (9.1 h ago), version 1.0.0, 943 engines | enabled entries {"events with": 479, "scheduler WITHOUT": 390}
- `14:45:11` the directory's own run is 05:40 UTC: 1.1.0 writes it then
## E. the bucket's engine list and the monitor's memory of notices

- `14:45:11` ✅ the bucket's engine list was written 2026-12-03T14:33:35
- `14:45:11` notices remembered for 1715 documents | weekly reminder last sent: never
- `14:45:11` ✅ clean

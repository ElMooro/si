# ops 7206 - freshness monitor 3.1.0 and engine directory 1.1.0, live (read-only), 2026-12-06T15:24+00:00

**Status:** success  
**Duration:** 2.6s  
**Finished:** 2026-12-06T15:24:08+00:00  

## Data

| findings | fresh | notice | tracked |
|---|---|---|---|
| 401 | 1072 | 11 | 1630 |

## Log
- `15:24:05` the monitor's first own run with the new code is 07:57 UTC 2026-12-04: it should be behind us
## A. the two functions

- `15:24:06` ✅ justhodl-fleet-freshness-monitor: code of 12-03 14:39 UTC, state Active / Successful, limit 600 s, 512 MB | alias live -> version 4 (code of 12-03 14:39 UTC, limit 600 s)
- `15:24:06` ✅ justhodl-engine-registry: code of 12-03 14:38 UTC, state Active / Successful, limit 300 s, 512 MB
## B. the monitor's last runs, from its own log

- `15:24:07`   12-04 07:57:22 [freshness-monitor] v3.1.0 run_id=20261204_075722
- `15:24:07`   12-04 07:57:22 [freshness-monitor] 1 rule(s) in manifest
- `15:24:07`   12-04 07:57:22 [freshness-monitor] schedules=796 documents_with_writer=1533
- `15:24:07`   12-04 07:57:23 [freshness-monitor] enumerated=1245 truncated=False
- `15:24:07`   12-04 07:59:45 [freshness-monitor] tracked=1630  stale=0  fresh=1075  invalid/empty=0  source_stale=249  missing=34
- `15:24:07`   12-04 07:59:45 [freshness-monitor] findings=386 with_live_schedule=134 new=13 cleared=91 unverified=169 compared=True
- `15:24:07`   12-04 07:59:47 [telegram] DELIVERY_FAILED
- `15:24:07`   12-04 07:59:49 [freshness-monitor] engines_asked=89 failing_or_idle=6
- `15:24:07`   12-04 07:59:49 [telegram] DELIVERY_FAILED
- `15:24:07`   12-04 07:59:49 [freshness-monitor] done tracked=1630 mode=normal
- `15:24:07`   12-04 07:59:49 run took 148 s, 211 MB of 512 MB
- `15:24:07`   12-05 07:57:22 [freshness-monitor] v3.1.0 run_id=20261205_075722
- `15:24:07`   12-05 07:57:22 [freshness-monitor] 1 rule(s) in manifest
- `15:24:07`   12-05 07:57:22 [freshness-monitor] schedules=796 documents_with_writer=1533
- `15:24:07`   12-05 07:57:23 [freshness-monitor] enumerated=1245 truncated=False
- `15:24:07`   12-05 07:59:45 [freshness-monitor] tracked=1630  stale=0  fresh=1072  invalid/empty=0  source_stale=252  missing=34
- `15:24:07`   12-05 07:59:45 [freshness-monitor] findings=395 with_live_schedule=137 new=12 cleared=3 unverified=163 compared=True
- `15:24:07`   12-05 07:59:47 [telegram] DELIVERY_FAILED
- `15:24:07`   12-05 07:59:48 [freshness-monitor] engines_asked=87 failing_or_idle=5
- `15:24:07`   12-05 07:59:49 [telegram] DELIVERY_FAILED
- `15:24:07`   12-05 07:59:49 [freshness-monitor] done tracked=1630 mode=normal
- `15:24:07`   12-05 07:59:49 run took 148 s, 230 MB of 512 MB
- `15:24:07`   12-06 07:57:22 [freshness-monitor] v3.1.0 run_id=20261206_075722
- `15:24:07`   12-06 07:57:22 [freshness-monitor] 1 rule(s) in manifest
- `15:24:07`   12-06 07:57:22 [freshness-monitor] schedules=796 documents_with_writer=1533
- `15:24:07`   12-06 07:57:23 [freshness-monitor] enumerated=1245 truncated=False
- `15:24:07`   12-06 07:59:43 [freshness-monitor] tracked=1630  stale=0  fresh=1072  invalid/empty=0  source_stale=252  missing=34
- `15:24:07`   12-06 07:59:43 [freshness-monitor] findings=401 with_live_schedule=143 new=11 cleared=5 unverified=157 compared=True
- `15:24:07`   12-06 07:59:46 [telegram] DELIVERY_FAILED
- `15:24:07`   12-06 07:59:47 [freshness-monitor] engines_asked=91 failing_or_idle=4
- `15:24:07`   12-06 07:59:47 [telegram] DELIVERY_FAILED
- `15:24:07`   12-06 07:59:47 [freshness-monitor] done tracked=1630 mode=normal
- `15:24:07`   12-06 07:59:48 run took 146 s, 234 MB of 512 MB
- `15:24:07` ✅ runs since the deploy say version ['3.1.0']
## C. the report in the bucket

- `15:24:07` written 2026-12-06T07:59:49 | generated_at 2026-12-06T07:59:47 | status DEGRADED | quiet False | notice raised 11, e-mail sent True, telegram sent False | run 145.83 s
- `15:24:07` states: {"FRESH": 1072, "UNKNOWN": 272, "SOURCE_STALE": 252, "MISSING": 34} | tracked 1630 | findings 401 | not fresh but only unverified 157
- `15:24:07` limit each document is held to: {"39 h (flat)": 1389, "40-120 h": 167, "121-260 h": 55, "over 260 h": 19} | rows naming their engine: 1368
- `15:24:07` ✅ the packed documents are read: not valid / empty now 0 []
- `15:24:07` ✅ documents of slower engines are held to their own schedule (241 of them)
- `15:24:07` ✅ the report is whole: 1630 rows, 1072 fresh
- `15:24:07`     newest finding: data/symdir/_state/fredupdates.json [SOURCE_STALE] written 41.55 h, own date 41.55 h, limit 39 h <- justhodl-symdir
- `15:24:07`     newest finding: data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json [UNKNOWN] written 49.82 h, own date None h, limit 39 h <- justhodl-repo
- `15:24:07`     newest finding: data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json [UNKNOWN] written 49.82 h, own date None h, limit 39 h <- justhodl-repo
- `15:24:07`     newest finding: data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json [UNKNOWN] written 49.82 h, own date None h, limit 39 h <- justhodl-repo
- `15:24:07`     newest finding: data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json [UNKNOWN] written 49.82 h, own date None h, limit 39 h <- justhodl-repo
- `15:24:07`     newest finding: data/ark-holdings-base.json [SOURCE_STALE] written 25.95 h, own date 49.95 h, limit 39 h <- justhodl-ark-holdings
- `15:24:07`     newest finding: data/gdelt-news.json [SOURCE_STALE] written 52.25 h, own date 52.25 h, limit 39 h <- justhodl-gdelt-sentiment
- `15:24:07`     newest finding: data/short-pressure.json [SOURCE_STALE] written 43.47 h, own date 54.97 h, limit 87 h <- justhodl-short-pressure
- `15:24:07`     newest finding: data/readthrough-state.json [UNKNOWN] written 57.79 h, own date None h, limit 39 h <- justhodl-readthrough
- `15:24:07`     newest finding: sec/company-tickers.json [UNKNOWN] written 57.9 h, own date None h, limit 39 h <- justhodl-deal-scanner
- `15:24:07`     newest finding: data/forensic-screen.json [SOURCE_STALE] written 38.51 h, own date 61.78 h, limit 39 h <- justhodl-forensic-screen
- `15:24:07`     newest finding: data/engine-manifest.json [SOURCE_STALE] written 65.41 h, own date 65.6 h, limit 39 h <- None
- `15:24:07`     newest finding: asia/tw-orders-levels.json [UNKNOWN] written 65.95 h, own date None h, limit 39 h <- justhodl-asia-leads
- `15:24:07`     newest finding: data/treasury-noise-history.json [UNKNOWN] written 66.47 h, own date None h, limit 39 h <- justhodl-treasury-noise
- `15:24:07`     newest finding: data/cq-catalog.json [UNKNOWN] written 69.07 h, own date None h, limit 39 h <- justhodl-cq-feed
- `15:24:07` ✅ the report was written by the monitor's own run of 12-04 (not a quiet one)
- `15:24:07` that run's notice: raised 11, e-mail sent True
- `15:24:07` ✅ the notice named 11 document(s) - not the hundreds of before
## D. the engine directory

- `15:24:07` written 2026-12-06T05:40:58 (9.7 h ago), version 1.1.0, 945 engines | enabled entries {"events with": 472, "scheduler with": 389}
- `15:24:07` ✅ the directory is 1.1.0 and carries the Scheduler expressions (0 without)
## E. the bucket's engine list and the monitor's memory of notices

- `15:24:08` ✅ the bucket's engine list was written 2026-12-03T14:33:35
- `15:24:08` notices remembered for 1722 documents | weekly reminder last sent: 2026-12-04T07:59:47
- `15:24:08` ✅ clean

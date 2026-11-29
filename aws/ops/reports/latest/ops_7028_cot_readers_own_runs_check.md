# 7028 - the CFTC bank's readers on their own schedules, 2026-11-29T22:49+00:00

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-11-29T22:49:22+00:00  

## Data

| failed_checks | newest_report |
|---|---|
| 0 | 2026-11-17 |

## Log
## 1. The schedules as they stand

- `22:49:15` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:49:15` ✅ cftc-cot-weekly-update: cron(57 21 * * ? *) | ENABLED | ['cftc-futures-positioning-agent']
- `22:49:15` ✅ crypto-cot-sched: cron(59 21 * * ? *) | ENABLED | ['justhodl-crypto-cot']
- `22:49:15` ✅ cot-feed-daily: cron(4 22 * * ? *) | ENABLED | ['justhodl-cot-feed']
- `22:49:15` ✅ justhodl-cot-tracker-weekly: cron(6 22 * * ? *) | ENABLED | ['justhodl-cot-tracker']
- `22:49:15` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
- `22:49:15` ✅ justhodl-cftc-deep-view-sched: cron(12 22 * * ? *) | ENABLED | ['justhodl-cftc-deep-view']
## 2. Runs since go-live

- `22:49:16` justhodl-cftc-full-datasets: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:16`    11-29 21:41:34 Duration: 47889.72 ms Billed Duration: 48434 ms Memory Size: 1024 MB Max Memory Used: 465 MB Init Duration: 544.19 ms XRAY TraceId: 1-6b0c9b
- `22:49:16` ✅ justhodl-cftc-full-datasets: no timeout, error or unreadable bank since go-live
- `22:49:16` ✅ justhodl-cftc-full-datasets ran at its own time 11-29 21:40 (['21:41:34'])
- `22:49:16` ✅ justhodl-cftc-full-datasets: at most one run a day
- `22:49:17` cftc-futures-positioning-agent: 7 runs (by day {'11-29': 7}), 0 trouble lines
- `22:49:17`    11-29 16:34:38 Duration: 2646.84 ms Billed Duration: 3229 ms Memory Size: 512 MB Max Memory Used: 104 MB Init Duration: 581.20 ms XRAY TraceId: 1-6b0c541b-
- `22:49:17`    11-29 21:57:24 Duration: 1963.31 ms Billed Duration: 2453 ms Memory Size: 512 MB Max Memory Used: 104 MB Init Duration: 489.27 ms XRAY TraceId: 1-6b0c9fc1-
- `22:49:17`    11-29 22:07:28 Duration: 2720.24 ms Billed Duration: 3271 ms Memory Size: 512 MB Max Memory Used: 104 MB Init Duration: 550.62 ms XRAY TraceId: 1-6b0ca21d-
- `22:49:17` ✅ cftc-futures-positioning-agent: no timeout, error or unreadable bank since go-live
- `22:49:17` ✅ cftc-futures-positioning-agent ran at its own time 11-29 21:57 (['21:57:24', '22:07:28'])
- `22:49:17` justhodl-crypto-cot: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:17`    11-29 21:59:53 Duration: 4464.23 ms Billed Duration: 4999 ms Memory Size: 256 MB Max Memory Used: 93 MB Init Duration: 534.69 ms XRAY TraceId: 1-6b0ca054-1
- `22:49:17` ✅ justhodl-crypto-cot: no timeout, error or unreadable bank since go-live
- `22:49:17` ✅ justhodl-crypto-cot ran at its own time 11-29 21:59 (['21:59:53'])
- `22:49:17` ✅ justhodl-crypto-cot: at most one run a day
- `22:49:18` justhodl-cot-feed: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:18`    11-29 22:04:37 Duration: 8089.21 ms Billed Duration: 8601 ms Memory Size: 512 MB Max Memory Used: 105 MB Init Duration: 511.06 ms XRAY TraceId: 1-6b0ca16d-
- `22:49:18` ✅ justhodl-cot-feed: no timeout, error or unreadable bank since go-live
- `22:49:18` ✅ justhodl-cot-feed ran at its own time 11-29 22:04 (['22:04:37'])
- `22:49:18` ✅ justhodl-cot-feed: at most one run a day
- `22:49:19` justhodl-cot-tracker: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:19`    11-29 22:06:07 Duration: 1937.47 ms Billed Duration: 2448 ms Memory Size: 512 MB Max Memory Used: 117 MB Init Duration: 509.56 ms XRAY TraceId: 1-6b0ca1cc-
- `22:49:19` ✅ justhodl-cot-tracker: no timeout, error or unreadable bank since go-live
- `22:49:19` ✅ justhodl-cot-tracker ran at its own time 11-29 22:06 (['22:06:07'])
- `22:49:19` ✅ justhodl-cot-tracker: at most one run a day
- `22:49:20` justhodl-cot-extremes-scanner: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:20`    11-29 22:11:22 Duration: 36596.08 ms Billed Duration: 37141 ms Memory Size: 2048 MB Max Memory Used: 930 MB Init Duration: 544.87 ms XRAY TraceId: 1-6b0ca2
- `22:49:20` ✅ justhodl-cot-extremes-scanner: no timeout, error or unreadable bank since go-live
- `22:49:20` ✅ justhodl-cot-extremes-scanner ran at its own time 11-29 22:10 (['22:11:22'])
- `22:49:20` ✅ justhodl-cot-extremes-scanner: at most one run a day
- `22:49:20` justhodl-cftc-deep-view: 1 runs (by day {'11-29': 1}), 0 trouble lines
- `22:49:20`    11-29 22:12:37 Duration: 201.01 ms Billed Duration: 685 ms Memory Size: 1024 MB Max Memory Used: 93 MB Init Duration: 483.17 ms XRAY TraceId: 1-6b0ca354-6a
- `22:49:20` ✅ justhodl-cftc-deep-view: no timeout, error or unreadable bank since go-live
- `22:49:20` ✅ justhodl-cftc-deep-view ran at its own time 11-29 22:12 (['22:12:37'])
- `22:49:20` ✅ justhodl-cftc-deep-view: at most one run a day
## 3. What they wrote

- `22:49:21` bank: {"version": "2.1.0", "phase": "STEADY", "generated_at": "2026-11-29T21:40:47+00:00", "newest_report": "2026-11-17", "years_missing": 0, "reports_agree_on_newest": true, "markets_index": {"key": "data/warm/cftc/history/markets.json", "markets": {"disagg": 663, "disagg_combined": 693, "legacy": 965, "legacy_combined": 955, "tff": 149, "tff_combined": 150}, "schema": "cftc-markets.v1", "years_indexed": 157, "years_pending": 0}}
- `22:49:21`    its last run: {"at": "2026-11-29T21:40:47+00:00", "seconds": 22.9, "planned": 12, "pulled": [], "unchanged": 12, "failed": [], "retried": 0, "not_reached": 0}
- `22:49:21` ✅ the bank is whole: six reports, the index complete, its last run failed on nothing
- `22:49:21` ✅ the agent's cache: 29 contracts from the bank, all on ['2026-11-17'] (warehouse CFTC bank (data/warm/cftc/history/))
- `22:49:21` ✅ the agent's cache was written by its own run of 11-29 21:57 (2026-11-29T21:57:24.029550Z)
- `22:49:21` ✅ crypto COT: version 1.1, Bitcoin report 2026-11-17, asset managers 2285 (2 percentile), leveraged funds -1211
- `22:49:21` ✅ the crypto COT document was written by its own run of 11-29 21:59 (2026-11-29T21:59:48Z)
- `22:49:21` ✅ the COT feed: cot-feed v2.0 bank, 259 of 318 series resolved in 8.0 s; by report date {'2023-06-13': 57, '2026-11-17': 201, '2026-03-03': 1}; by data set {'yw9f-hn96': 53, 'gpe5-46if': 159, 'jun7-fc8e': 16, '6dca-aqww': 30, '72hh-3qpy': 1}
- `22:49:21` ✅ the COT feed's document was written by its own run of 11-29 22:04 (2026-11-29T22:04:37.846157+00:00)
- `22:49:21` ✅ the COT tracker: 61 contracts, newest report 2026-11-17, CFTC legacy futures-only report, read from the warehouse's CFTC bank (data/warm/cftc/history/); extremes long 8, short 16
- `22:49:21` ✅ the COT tracker's document was written by its own run of 11-29 22:06 (2026-11-29T22:06:06.907250+00:00)
- `22:49:21` ✅ the COT desk: 3.1.0 on the report of 2026-11-17 (12 days old, current for 13); next due 2026-11-30; the first publication {'ok': 35, 'stale_report': 1}, notification NO_CLUSTER; the engine's record of a sent report: None
- `22:49:21` ✅ the COT desk's document was written by its own run of 11-29 22:10 (2026-11-29T22:10:46.230945+00:00)
- `22:49:22`    deep view: written 2026-11-29T22:12:37.098561+00:00, state NORMAL_POSITIONING, 0 contracts with z-scores (it has levels only: the agent's cache holds eight weeks, its z-scores need twelve)
- `22:49:22` ✅ the deep view's document was written by its own run of 11-29 22:12 (2026-11-29T22:12:37.098561+00:00)
## 4. Has the next report arrived

- `22:49:22` the bank's newest report: 2026-11-17; the desk says the next is due 2026-11-30 (moved by Thanksgiving Day)
- `22:49:22` ✅ read-only: nothing written, nothing invoked

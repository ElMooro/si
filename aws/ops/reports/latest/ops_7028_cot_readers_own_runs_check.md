# 7028 - the CFTC bank's readers on their own schedules, 2026-11-30T22:36+00:00

**Status:** success  
**Duration:** 12.1s  
**Finished:** 2026-11-30T22:36:29+00:00  

## Data

| failed_checks | newest_report |
|---|---|
| 0 | 2026-11-24 |

## Log
## 1. The schedules as they stand

- `22:36:17` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:36:18` ✅ cftc-cot-weekly-update: cron(57 21 * * ? *) | ENABLED | ['cftc-futures-positioning-agent']
- `22:36:18` ✅ crypto-cot-sched: cron(59 21 * * ? *) | ENABLED | ['justhodl-crypto-cot']
- `22:36:18` ✅ cot-feed-daily: cron(4 22 * * ? *) | ENABLED | ['justhodl-cot-feed']
- `22:36:18` ✅ justhodl-cot-tracker-weekly: cron(6 22 * * ? *) | ENABLED | ['justhodl-cot-tracker']
- `22:36:18` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
- `22:36:18` ✅ justhodl-cftc-deep-view-sched: cron(12 22 * * ? *) | ENABLED | ['justhodl-cftc-deep-view']
## 2. Runs since go-live

- `22:36:19` justhodl-cftc-full-datasets: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:19`    11-29 21:41:34 Duration: 47889.72 ms Billed Duration: 48434 ms Memory Size: 1024 MB Max Memory Used: 465 MB Init Duration: 544.19 ms XRAY TraceId: 1-6b0c9b
- `22:36:19`    11-30 21:42:17 Duration: 90421.16 ms Billed Duration: 90968 ms Memory Size: 1024 MB Max Memory Used: 507 MB Init Duration: 546.58 ms XRAY TraceId: 1-6b0ded
- `22:36:19` ✅ justhodl-cftc-full-datasets: no timeout, error or unreadable bank since go-live
- `22:36:19` ✅ justhodl-cftc-full-datasets ran at its own time 11-30 21:40 (['21:42:17'])
- `22:36:19` ✅ justhodl-cftc-full-datasets: at most one run a day
- `22:36:22` cftc-futures-positioning-agent: 14 runs (by day {'11-29': 7, '11-30': 7}), 0 trouble lines
- `22:36:22`    11-30 19:40:01 Duration: 2668.83 ms Billed Duration: 3207 ms Memory Size: 512 MB Max Memory Used: 104 MB Init Duration: 537.39 ms XRAY TraceId: 1-6b0dd10e-
- `22:36:22`    11-30 21:57:24 Duration: 2202.34 ms Billed Duration: 2767 ms Memory Size: 512 MB Max Memory Used: 105 MB Init Duration: 563.67 ms XRAY TraceId: 1-6b0df141-
- `22:36:22`    11-30 22:07:29 Duration: 2653.14 ms Billed Duration: 3180 ms Memory Size: 512 MB Max Memory Used: 105 MB Init Duration: 526.11 ms XRAY TraceId: 1-6b0df39d-
- `22:36:22` ✅ cftc-futures-positioning-agent: no timeout, error or unreadable bank since go-live
- `22:36:22` ✅ cftc-futures-positioning-agent ran at its own time 11-30 21:57 (['21:57:24', '22:07:29'])
- `22:36:23` justhodl-crypto-cot: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:23`    11-29 21:59:53 Duration: 4464.23 ms Billed Duration: 4999 ms Memory Size: 256 MB Max Memory Used: 93 MB Init Duration: 534.69 ms XRAY TraceId: 1-6b0ca054-1
- `22:36:23`    11-30 21:59:53 Duration: 4348.49 ms Billed Duration: 4829 ms Memory Size: 256 MB Max Memory Used: 94 MB Init Duration: 480.49 ms XRAY TraceId: 1-6b0df1d4-6
- `22:36:23` ✅ justhodl-crypto-cot: no timeout, error or unreadable bank since go-live
- `22:36:23` ✅ justhodl-crypto-cot ran at its own time 11-30 21:59 (['21:59:53'])
- `22:36:23` ✅ justhodl-crypto-cot: at most one run a day
- `22:36:24` justhodl-cot-feed: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:24`    11-29 22:04:37 Duration: 8089.21 ms Billed Duration: 8601 ms Memory Size: 512 MB Max Memory Used: 105 MB Init Duration: 511.06 ms XRAY TraceId: 1-6b0ca16d-
- `22:36:24`    11-30 22:04:38 Duration: 8237.09 ms Billed Duration: 8692 ms Memory Size: 512 MB Max Memory Used: 105 MB Init Duration: 454.64 ms XRAY TraceId: 1-6b0df2ed-
- `22:36:24` ✅ justhodl-cot-feed: no timeout, error or unreadable bank since go-live
- `22:36:24` ✅ justhodl-cot-feed ran at its own time 11-30 22:04 (['22:04:38'])
- `22:36:24` ✅ justhodl-cot-feed: at most one run a day
- `22:36:26` justhodl-cot-tracker: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:26`    11-29 22:06:07 Duration: 1937.47 ms Billed Duration: 2448 ms Memory Size: 512 MB Max Memory Used: 117 MB Init Duration: 509.56 ms XRAY TraceId: 1-6b0ca1cc-
- `22:36:26`    11-30 22:06:07 Duration: 2023.24 ms Billed Duration: 2509 ms Memory Size: 512 MB Max Memory Used: 117 MB Init Duration: 485.19 ms XRAY TraceId: 1-6b0df34c-
- `22:36:26` ✅ justhodl-cot-tracker: no timeout, error or unreadable bank since go-live
- `22:36:26` ✅ justhodl-cot-tracker ran at its own time 11-30 22:06 (['22:06:07'])
- `22:36:26` ✅ justhodl-cot-tracker: at most one run a day
- `22:36:27` justhodl-cot-extremes-scanner: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:27`    11-29 22:11:22 Duration: 36596.08 ms Billed Duration: 37141 ms Memory Size: 2048 MB Max Memory Used: 930 MB Init Duration: 544.87 ms XRAY TraceId: 1-6b0ca2
- `22:36:27`    11-30 22:11:24 Duration: 38731.43 ms Billed Duration: 39300 ms Memory Size: 2048 MB Max Memory Used: 915 MB Init Duration: 567.84 ms XRAY TraceId: 1-6b0df4
- `22:36:27` ✅ justhodl-cot-extremes-scanner: no timeout, error or unreadable bank since go-live
- `22:36:27` ✅ justhodl-cot-extremes-scanner ran at its own time 11-30 22:10 (['22:11:24'])
- `22:36:27` ✅ justhodl-cot-extremes-scanner: at most one run a day
- `22:36:28` justhodl-cftc-deep-view: 2 runs (by day {'11-29': 1, '11-30': 1}), 0 trouble lines
- `22:36:28`    11-29 22:12:37 Duration: 201.01 ms Billed Duration: 685 ms Memory Size: 1024 MB Max Memory Used: 93 MB Init Duration: 483.17 ms XRAY TraceId: 1-6b0ca354-6a
- `22:36:28`    11-30 22:12:37 Duration: 312.42 ms Billed Duration: 724 ms Memory Size: 1024 MB Max Memory Used: 93 MB Init Duration: 411.56 ms XRAY TraceId: 1-6b0df4d4-1c
- `22:36:28` ✅ justhodl-cftc-deep-view: no timeout, error or unreadable bank since go-live
- `22:36:28` ✅ justhodl-cftc-deep-view ran at its own time 11-30 22:12 (['22:12:37'])
- `22:36:28` ✅ justhodl-cftc-deep-view: at most one run a day
## 3. What they wrote

- `22:36:28` bank: {"version": "2.1.0", "phase": "STEADY", "generated_at": "2026-11-30T21:40:47+00:00", "newest_report": "2026-11-24", "years_missing": 0, "reports_agree_on_newest": true, "markets_index": {"key": "data/warm/cftc/history/markets.json", "markets": {"disagg": 664, "disagg_combined": 694, "legacy": 966, "legacy_combined": 956, "tff": 149, "tff_combined": 150}, "schema": "cftc-markets.v1", "years_indexed": 157, "years_pending": 0}}
- `22:36:28`    its last run: {"at": "2026-11-30T21:40:47+00:00", "seconds": 44.1, "planned": 12, "pulled": ["tff 2026", "disagg 2026", "legacy 2026", "tff_combined 2026", "disagg_combined 2026", "legacy_combined 2026"], "unchanged": 6, "failed": [], "retried": 0, "not_reached": 0}
- `22:36:28` ✅ the bank is whole: six reports, the index complete, its last run failed on nothing
- `22:36:29` ✅ the agent's cache: 29 contracts from the bank, all on ['2026-11-24'] (warehouse CFTC bank (data/warm/cftc/history/))
- `22:36:29` ✅ the agent's cache was written by its own run of 11-30 21:57 (2026-11-30T21:57:24.246515Z)
- `22:36:29` ✅ crypto COT: version 1.1, Bitcoin report 2026-11-24, asset managers 1205 (1 percentile), leveraged funds -941
- `22:36:29` ✅ the crypto COT document was written by its own run of 11-30 21:59 (2026-11-30T21:59:48Z)
- `22:36:29` ✅ the COT feed: cot-feed v2.0 bank, 258 of 318 series resolved in 8.2 s; by report date {'2023-06-13': 57, '2026-11-24': 200, '2026-03-03': 1}; by data set {'yw9f-hn96': 53, 'gpe5-46if': 158, 'jun7-fc8e': 16, '6dca-aqww': 30, '72hh-3qpy': 1}
- `22:36:29` ✅ the COT feed's document was written by its own run of 11-30 22:04 (2026-11-30T22:04:37.976590+00:00)
- `22:36:29` ✅ the COT tracker: 61 contracts, newest report 2026-11-24, CFTC legacy futures-only report, read from the warehouse's CFTC bank (data/warm/cftc/history/); extremes long 8, short 17
- `22:36:29` ✅ the COT tracker's document was written by its own run of 11-30 22:06 (2026-11-30T22:06:06.912172+00:00)
- `22:36:29` ✅ the COT desk: 3.1.0 on the report of 2026-11-24 (6 days old, current for 10); next due 2026-12-04; the first publication {'ok': 35, 'stale_report': 1}, notification NO_CLUSTER; the engine's record of a sent report: None
- `22:36:29` ✅ the COT desk's document was written by its own run of 11-30 22:10 (2026-11-30T22:10:46.009506+00:00)
- `22:36:29`    deep view: written 2026-11-30T22:12:37.145473+00:00, state NORMAL_POSITIONING, 0 contracts with z-scores (it has levels only: the agent's cache holds eight weeks, its z-scores need twelve)
- `22:36:29` ✅ the deep view's document was written by its own run of 11-30 22:12 (2026-11-30T22:12:37.145473+00:00)
## 4. Has the next report arrived

- `22:36:29` the bank's newest report: 2026-11-24; the desk says the next is due 2026-12-04
- `22:36:29` ✅ read-only: nothing written, nothing invoked

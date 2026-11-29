# 7023 - the CFTC bank and the COT desk on their own schedules, 2026-11-29T22:56+00:00

**Status:** success  
**Duration:** 3.7s  
**Finished:** 2026-11-29T22:56:45+00:00  

## Data

| failed_checks | next_report_read | report_date |
|---|---|---|
| 0 | False | 2026-11-17 |

## Log
## 1. The schedules as they stand

- `22:56:41` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:56:42` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
## 2. Runs since go-live

- `22:56:43` justhodl-cftc-full-datasets: 3 runs, 0 error lines
- `22:56:43`   11-28 22:36 Duration: 197603.65 ms Billed Duration: 198058 ms Memory Size: 1024 MB Max Memory Used: 546 MB Init Duration: 453.63 ms XRAY TraceId: 1-6b0b56ac-5541d
- `22:56:43`   11-29 01:26 Duration: 251675.61 ms Billed Duration: 252187 ms Memory Size: 1024 MB Max Memory Used: 596 MB Init Duration: 510.84 ms XRAY TraceId: 1-6b0b7e48-223da
- `22:56:43`   11-29 21:41 Duration: 47889.72 ms Billed Duration: 48434 ms Memory Size: 1024 MB Max Memory Used: 465 MB Init Duration: 544.19 ms XRAY TraceId: 1-6b0c9bde-6dd93f9
- `22:56:43` ✅ justhodl-cftc-full-datasets: no error since go-live
- `22:56:43`   runs by day: {"2026-11-28": 1, "2026-11-29": 2}
- `22:56:43`   of these, 1 on 2026-11-29 between 01:20 and 01:30 UTC was the disclosed run by hand of ops 7026
- `22:56:43` ✅ justhodl-cftc-full-datasets: at most one run of its own a day after the go-live day
- `22:56:44` justhodl-cot-extremes-scanner: 3 runs, 0 error lines
- `22:56:44`   11-28 22:37 Duration: 30620.90 ms Billed Duration: 31060 ms Memory Size: 2048 MB Max Memory Used: 931 MB Init Duration: 438.88 ms XRAY TraceId: 1-6b0b5775-5172826
- `22:56:44`   11-29 01:27 Duration: 37303.92 ms Billed Duration: 37854 ms Memory Size: 2048 MB Max Memory Used: 927 MB Init Duration: 549.36 ms XRAY TraceId: 1-6b0b7f59-12e5745
- `22:56:44`   11-29 22:11 Duration: 36596.08 ms Billed Duration: 37141 ms Memory Size: 2048 MB Max Memory Used: 930 MB Init Duration: 544.87 ms XRAY TraceId: 1-6b0ca2e5-188dd28
- `22:56:44` ✅ justhodl-cot-extremes-scanner: no error since go-live
- `22:56:44`   runs by day: {"2026-11-28": 1, "2026-11-29": 2}
- `22:56:44`   of these, 1 on 2026-11-29 between 01:20 and 01:30 UTC was the disclosed run by hand of ops 7026
- `22:56:44` ✅ justhodl-cot-extremes-scanner: at most one run of its own a day after the go-live day
- `22:56:44` whole days since go-live: 1 (so about that many own runs of each are due)
## 3. The bank

- `22:56:45` manifest: {"version": "2.1.0", "phase": "STEADY", "generated_at": "2026-11-29T21:40:47+00:00", "newest_report": "2026-11-17", "years_missing": 0, "reports_agree_on_newest": true}
- `22:56:45` its last run: {"at": "2026-11-29T21:40:47+00:00", "seconds": 22.9, "planned": 12, "pulled": [], "unchanged": 12, "failed": [], "retried": 0, "not_reached": 0}
- `22:56:45` ✅ the bank is whole and its last run failed on nothing (manifest 1.3 h old)
- `22:56:45` ✅ the bank ran within the last day on its own
## 4. The desk

- `22:56:45` desk: version 3.1.0, report 2026-11-17 (12 days old), built 2026-11-29T22:10:46 (0.8 h ago), first read 2026-11-28T22:36:38, prices to 2026-11-27; 378 markets
- `22:56:45` ✅ the desk is on the bank's newest report (2026-11-17)
- `22:56:45` ✅ the desk was built within the last day on its own
- `22:56:45` v2: built 2026-11-29T22:10:46, statuses {'ok': 35, 'stale_report': 1}, extremes 3, clusters 0, notification NO_CLUSTER
- `22:56:45` summary: {"role": "spec", "window": "3y", "leaders": 62, "leaders_ranked": 60, "high": ["6S", "MFS"], "low": ["NG", "6E", "SI", "KC", "LE", "HE", "MME", "PL", "DC"], "flipped": [], "markets": 378, "markets_ranked": 299}
- `22:56:45` the dollar bet: {"date": "2026-11-17", "usd": 33975169639, "d1": 3.0, "p": {"1y": 73.1, "3y": 88.5, "5y": 93.1, "10y": 94.2, "all": 89.6}}
## 5. Has the next report arrived

- `22:56:45` the report for 2026-11-24 has not been published or read yet (the desk still shows 2026-11-17, 12 days old)
- `22:56:45` ✅ read-only: nothing written, nothing invoked

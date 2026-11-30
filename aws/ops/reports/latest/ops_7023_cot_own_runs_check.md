# 7023 - the CFTC bank and the COT desk on their own schedules, 2026-11-30T22:37+00:00

**Status:** success  
**Duration:** 5.5s  
**Finished:** 2026-11-30T22:37:12+00:00  

## Data

| failed_checks | next_report_read | report_date |
|---|---|---|
| 0 | True | 2026-11-24 |

## Log
## 1. The schedules as they stand

- `22:37:07` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:37:07` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
## 2. Runs since go-live

- `22:37:09` justhodl-cftc-full-datasets: 4 runs, 0 error lines
- `22:37:09`   11-28 22:36 Duration: 197603.65 ms Billed Duration: 198058 ms Memory Size: 1024 MB Max Memory Used: 546 MB Init Duration: 453.63 ms XRAY TraceId: 1-6b0b56ac-5541d
- `22:37:09`   11-29 01:26 Duration: 251675.61 ms Billed Duration: 252187 ms Memory Size: 1024 MB Max Memory Used: 596 MB Init Duration: 510.84 ms XRAY TraceId: 1-6b0b7e48-223da
- `22:37:09`   11-29 21:41 Duration: 47889.72 ms Billed Duration: 48434 ms Memory Size: 1024 MB Max Memory Used: 465 MB Init Duration: 544.19 ms XRAY TraceId: 1-6b0c9bde-6dd93f9
- `22:37:09`   11-30 21:42 Duration: 90421.16 ms Billed Duration: 90968 ms Memory Size: 1024 MB Max Memory Used: 507 MB Init Duration: 546.58 ms XRAY TraceId: 1-6b0ded5e-6fe90dd
- `22:37:09` ✅ justhodl-cftc-full-datasets: no error since go-live
- `22:37:09`   runs by day: {"2026-11-28": 1, "2026-11-29": 2, "2026-11-30": 1}
- `22:37:09`   of these, 1 on 2026-11-29 between 01:20 and 01:30 UTC was the disclosed run by hand of ops 7026
- `22:37:09` ✅ justhodl-cftc-full-datasets: at most one run of its own a day after the go-live day
- `22:37:11` justhodl-cot-extremes-scanner: 4 runs, 0 error lines
- `22:37:11`   11-28 22:37 Duration: 30620.90 ms Billed Duration: 31060 ms Memory Size: 2048 MB Max Memory Used: 931 MB Init Duration: 438.88 ms XRAY TraceId: 1-6b0b5775-5172826
- `22:37:11`   11-29 01:27 Duration: 37303.92 ms Billed Duration: 37854 ms Memory Size: 2048 MB Max Memory Used: 927 MB Init Duration: 549.36 ms XRAY TraceId: 1-6b0b7f59-12e5745
- `22:37:11`   11-29 22:11 Duration: 36596.08 ms Billed Duration: 37141 ms Memory Size: 2048 MB Max Memory Used: 930 MB Init Duration: 544.87 ms XRAY TraceId: 1-6b0ca2e5-188dd28
- `22:37:11`   11-30 22:11 Duration: 38731.43 ms Billed Duration: 39300 ms Memory Size: 2048 MB Max Memory Used: 915 MB Init Duration: 567.84 ms XRAY TraceId: 1-6b0df465-1ec4793
- `22:37:11` ✅ justhodl-cot-extremes-scanner: no error since go-live
- `22:37:11`   runs by day: {"2026-11-28": 1, "2026-11-29": 2, "2026-11-30": 1}
- `22:37:11`   of these, 1 on 2026-11-29 between 01:20 and 01:30 UTC was the disclosed run by hand of ops 7026
- `22:37:11` ✅ justhodl-cot-extremes-scanner: at most one run of its own a day after the go-live day
- `22:37:11` whole days since go-live: 2 (so about that many own runs of each are due)
## 3. The bank

- `22:37:12` manifest: {"version": "2.1.0", "phase": "STEADY", "generated_at": "2026-11-30T21:40:47+00:00", "newest_report": "2026-11-24", "years_missing": 0, "reports_agree_on_newest": true}
- `22:37:12` its last run: {"at": "2026-11-30T21:40:47+00:00", "seconds": 44.1, "planned": 12, "pulled": ["tff 2026", "disagg 2026", "legacy 2026", "tff_combined 2026", "disagg_combined 2026", "legacy_combined 2026"], "unchanged": 6, "failed": [], "retried": 0, "not_reached": 0}
- `22:37:12` ✅ the bank is whole and its last run failed on nothing (manifest 0.9 h old)
- `22:37:12` ✅ the bank ran within the last day on its own
## 4. The desk

- `22:37:12` desk: version 3.1.0, report 2026-11-24 (6 days old), built 2026-11-30T22:10:46 (0.4 h ago), first read 2026-11-30T22:10:46, prices to 2026-11-29; 381 markets
- `22:37:12` ✅ the desk is on the bank's newest report (2026-11-24)
- `22:37:12` ✅ the desk was built within the last day on its own
- `22:37:12` v2: built 2026-11-30T22:10:46, statuses {'ok': 35, 'stale_report': 1}, extremes 4, clusters 0, notification NO_CLUSTER
- `22:37:12` summary: {"role": "spec", "window": "3y", "leaders": 62, "leaders_ranked": 60, "high": ["6S", "ZB", "EMD"], "low": ["NG", "OJ", "HE", "CL", "KC", "SI", "PL", "6E", "DC"], "flipped": ["RTY", "ZB", "ZQ", "SR1"], "markets": 381, "markets_ranked": 304}
- `22:37:12` the dollar bet: {"date": "2026-11-24", "usd": 28376444740, "d1": -5.599, "p": {"1y": 63.5, "3y": 81.4, "5y": 88.8, "10y": 87.5, "all": 83.0}}
## 5. Has the next report arrived

- `22:37:12` the report for 2026-11-24 is read: first read 2026-11-30T22:10:46 UTC; v2 ranks are current again
- `22:37:12` ✅ with a report inside its 10 days the v2 publication ranks again ({'ok': 35, 'stale_report': 1})
- `22:37:12` ✅ read-only: nothing written, nothing invoked

# 7023 - the CFTC bank and the COT desk on their own schedules, 2026-11-29T22:49+00:00

**Status:** failure  
**Duration:** 4.7s  
**Finished:** 2026-11-29T22:50:01+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | next_report_read | report_date |
|---|---|---|
| 2 | False | 2026-11-17 |

## Log
## 1. The schedules as they stand

- `22:49:57` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:49:57` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
## 2. Runs since go-live

- `22:49:59` justhodl-cftc-full-datasets: 3 runs, 0 error lines
- `22:49:59`   11-28 22:36 Duration: 197603.65 ms Billed Duration: 198058 ms Memory Size: 1024 MB Max Memory Used: 546 MB Init Duration: 453.63 ms XRAY TraceId: 1-6b0b56ac-5541d
- `22:49:59`   11-29 01:26 Duration: 251675.61 ms Billed Duration: 252187 ms Memory Size: 1024 MB Max Memory Used: 596 MB Init Duration: 510.84 ms XRAY TraceId: 1-6b0b7e48-223da
- `22:49:59`   11-29 21:41 Duration: 47889.72 ms Billed Duration: 48434 ms Memory Size: 1024 MB Max Memory Used: 465 MB Init Duration: 544.19 ms XRAY TraceId: 1-6b0c9bde-6dd93f9
- `22:49:59` ✅ justhodl-cftc-full-datasets: no error since go-live
- `22:49:59`   runs by day: {"2026-11-28": 1, "2026-11-29": 2}
- `22:49:59` ✗ justhodl-cftc-full-datasets: at most one run a day after the go-live day: {'2026-11-29': 2}
- `22:50:00` justhodl-cot-extremes-scanner: 3 runs, 0 error lines
- `22:50:00`   11-28 22:37 Duration: 30620.90 ms Billed Duration: 31060 ms Memory Size: 2048 MB Max Memory Used: 931 MB Init Duration: 438.88 ms XRAY TraceId: 1-6b0b5775-5172826
- `22:50:00`   11-29 01:27 Duration: 37303.92 ms Billed Duration: 37854 ms Memory Size: 2048 MB Max Memory Used: 927 MB Init Duration: 549.36 ms XRAY TraceId: 1-6b0b7f59-12e5745
- `22:50:00`   11-29 22:11 Duration: 36596.08 ms Billed Duration: 37141 ms Memory Size: 2048 MB Max Memory Used: 930 MB Init Duration: 544.87 ms XRAY TraceId: 1-6b0ca2e5-188dd28
- `22:50:00` ✅ justhodl-cot-extremes-scanner: no error since go-live
- `22:50:00`   runs by day: {"2026-11-28": 1, "2026-11-29": 2}
- `22:50:00` ✗ justhodl-cot-extremes-scanner: at most one run a day after the go-live day: {'2026-11-29': 2}
- `22:50:00` whole days since go-live: 1 (so about that many own runs of each are due)
## 3. The bank

- `22:50:01` manifest: {"version": "2.1.0", "phase": "STEADY", "generated_at": "2026-11-29T21:40:47+00:00", "newest_report": "2026-11-17", "years_missing": 0, "reports_agree_on_newest": true}
- `22:50:01` its last run: {"at": "2026-11-29T21:40:47+00:00", "seconds": 22.9, "planned": 12, "pulled": [], "unchanged": 12, "failed": [], "retried": 0, "not_reached": 0}
- `22:50:01` ✅ the bank is whole and its last run failed on nothing (manifest 1.2 h old)
- `22:50:01` ✅ the bank ran within the last day on its own
## 4. The desk

- `22:50:01` desk: version 3.1.0, report 2026-11-17 (12 days old), built 2026-11-29T22:10:46 (0.7 h ago), first read 2026-11-28T22:36:38, prices to 2026-11-27; 378 markets
- `22:50:01` ✅ the desk is on the bank's newest report (2026-11-17)
- `22:50:01` ✅ the desk was built within the last day on its own
- `22:50:01` v2: built 2026-11-29T22:10:46, statuses {'ok': 35, 'stale_report': 1}, extremes 3, clusters 0, notification NO_CLUSTER
- `22:50:01` summary: {"role": "spec", "window": "3y", "leaders": 62, "leaders_ranked": 60, "high": ["6S", "MFS"], "low": ["NG", "6E", "SI", "KC", "LE", "HE", "MME", "PL", "DC"], "flipped": [], "markets": 378, "markets_ranked": 299}
- `22:50:01` the dollar bet: {"date": "2026-11-17", "usd": 33975169639, "d1": 3.0, "p": {"1y": 73.1, "3y": 88.5, "5y": 93.1, "10y": 94.2, "all": 89.6}}
## 5. Has the next report arrived

- `22:50:01` the report for 2026-11-24 has not been published or read yet (the desk still shows 2026-11-17, 12 days old)
- `22:50:01` ✗ 2 checks failed

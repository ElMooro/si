# 7023 - the CFTC bank and the COT desk on their own schedules, 2026-11-28T22:49+00:00

**Status:** success  
**Duration:** 1.6s  
**Finished:** 2026-11-28T22:50:01+00:00  

## Data

| failed_checks | next_report_read | report_date |
|---|---|---|
| 0 | False | 2026-11-17 |

## Log
## 1. The schedules as they stand

- `22:50:00` ✅ justhodl-cftc-full-daily: cron(40 21 * * ? *) | ENABLED | ['justhodl-cftc-full-datasets']
- `22:50:00` ✅ justhodl-cot-extremes-scanner-weekly: cron(10 22 * * ? *) | ENABLED | ['justhodl-cot-extremes-scanner']
## 2. Runs since go-live

- `22:50:00` justhodl-cftc-full-datasets: 1 runs, 0 error lines
- `22:50:00`   11-28 22:36 Duration: 197603.65 ms Billed Duration: 198058 ms Memory Size: 1024 MB Max Memory Used: 546 MB Init Duration: 453.63 ms XRAY TraceId: 1-6b0b56ac-5541d
- `22:50:00` ✅ justhodl-cftc-full-datasets: no error since go-live
- `22:50:00`   runs by day: {"2026-11-28": 1}
- `22:50:00` ✅ justhodl-cftc-full-datasets: at most one run a day after the go-live day
- `22:50:01` justhodl-cot-extremes-scanner: 1 runs, 0 error lines
- `22:50:01`   11-28 22:37 Duration: 30620.90 ms Billed Duration: 31060 ms Memory Size: 2048 MB Max Memory Used: 931 MB Init Duration: 438.88 ms XRAY TraceId: 1-6b0b5775-5172826
- `22:50:01` ✅ justhodl-cot-extremes-scanner: no error since go-live
- `22:50:01`   runs by day: {"2026-11-28": 1}
- `22:50:01` ✅ justhodl-cot-extremes-scanner: at most one run a day after the go-live day
- `22:50:01` whole days since go-live: 0 (so about that many own runs of each are due)
## 3. The bank

- `22:50:01` manifest: {"version": "2.0.0", "phase": "STEADY", "generated_at": "2026-11-28T22:33:16+00:00", "newest_report": "2026-11-17", "years_missing": 0, "reports_agree_on_newest": true}
- `22:50:01` its last run: {"at": "2026-11-28T22:33:16+00:00", "seconds": 157.1, "planned": 83, "pulled": ["tff 2026", "disagg 2026", "legacy 2026", "tff 2025", "disagg 2025", "legacy 2025", "tff 2024", "disagg 2024", "legacy 2024", "tff 2023", "disagg 2023", "legacy 2023", "tff 2022", "disagg 2022", "legacy 2022", "tff 2021", "disagg 2021", "legacy 2021", "tff 2020", "disagg 2020", "legacy 2020", "tff 2019", "disagg 2019", "legacy 2019", "tff 2018", "disagg 2018", "legacy 2018", "tff 2017", "disagg 2017", "legacy 2017", "tff 2016", "disagg 2016", "legacy 2016", "tff 2015", "disagg 2015", "legacy 2015", "tff 2014", "disagg 2014", "legacy 2014", "tff 2013", "disagg 2013", "legacy 2013", "tff 2012", "disagg 2012", "lega
- `22:50:01` ✅ the bank is whole and its last run failed on nothing (manifest 0.3 h old)
## 4. The desk

- `22:50:01` desk: version 3.0.0, report 2026-11-17 (11 days old), built 2026-11-28T22:36:38 (0.2 h ago), first read 2026-11-28T22:36:38, prices to 2026-11-27; 378 markets
- `22:50:01` ✅ the desk is on the bank's newest report (2026-11-17)
- `22:50:01` v2: built 2026-11-28T22:36:38, statuses {'stale_report': 36}, extremes 0, clusters 0, notification SUPPRESSED_AUDIT_REFRESH
- `22:50:01` summary: {"role": "spec", "window": "3y", "leaders": 62, "leaders_ranked": 60, "high": ["6S", "MFS"], "low": ["NG", "6E", "SI", "KC", "LE", "HE", "MME", "PL", "DC"], "flipped": [], "markets": 378, "markets_ranked": 299}
- `22:50:01` the dollar bet: {"date": "2026-11-17", "usd": 33975169639, "d1": 3.0, "p": {"1y": 73.1, "3y": 88.5, "5y": 93.1, "10y": 94.2, "all": 89.6}}
## 5. Has the next report arrived

- `22:50:01` the report for 2026-11-24 has not been published or read yet (the desk still shows 2026-11-17, 11 days old)
- `22:50:01` ✅ read-only: nothing written, nothing invoked

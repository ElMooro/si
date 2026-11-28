# 7021 - the COT rebuild goes live, 2026-11-28T22:33+00:00

**Status:** success  
**Duration:** 253.5s  
**Finished:** 2026-11-28T22:37:28+00:00  

## Data

| failed_checks | markets | report_date |
|---|---|---|
| 0 | 378 | 2026-11-17 |

## Log
## 1. The deployed code

- `22:33:14` justhodl-cftc-full-datasets: 1024 MB / 900 s, modified 2026-11-28T22:31:51, 359 files; carries VERSION = "2.0.0": True; every source file equals the repository's: True
- `22:33:15` justhodl-cot-extremes-scanner: 2048 MB / 420 s, modified 2026-11-28T22:32:18, 367 files; carries VERSION = "3.0.0": True; every source file equals the repository's: True
- `22:33:15` ✅ both functions run the committed code
- `22:33:15` ✅ the scanner has the memory its run needs (2048 MB, 420 s; a run peaks near 930 MB)
- `22:33:15` ✅ the bank has the time a first run needs (900 s; the dry runs took 253 and 348 s)
## 2. The two schedules

- `22:33:15` justhodl-cftc-full-daily before: cron(47 6 * * ? *) | ENABLED | targets ['justhodl-cftc-full-datasets']
- `22:33:15` ✅ justhodl-cftc-full-daily: applied -> now cron(40 21 * * ? *) | ENABLED | targets ['justhodl-cftc-full-datasets']
- `22:33:15` justhodl-cot-extremes-scanner-weekly before: cron(0 19 ? * FRI *) | ENABLED | targets ['justhodl-cot-extremes-scanner']
- `22:33:15` ✅ justhodl-cot-extremes-scanner-weekly: applied -> now cron(10 22 * * ? *) | ENABLED | targets ['justhodl-cot-extremes-scanner']
- `22:33:16` ✅ the declaration (live bucket and repository) names both new times: ['patched', 'patched']
## 3. The bank

- `22:33:16` before: no manifest - the history has never been banked
- `22:33:16` ONE-OFF RUN of justhodl-cftc-full-datasets started 22:33:16 UTC (asynchronous; watched through its manifest)
- `22:36:37` the run took about 201 s; its own report: {"at": "2026-11-28T22:33:16+00:00", "dry_run": false, "empty": [], "failed": [], "not_reached": 0, "planned": 83, "pulled": ["tff 2026", "disagg 2026", "legacy 2026", "tff 2025", "disagg 2025", "legacy 2025", "tff 2024", "disagg 2024", "legacy 2024", "tff 2023", "disagg 2023", "legacy 2023", "tff 2022", "disagg 2022", "legacy 2022", "tff 2021", "disagg 2021", "legacy 2021", "tff 2020", "disagg 2020", "legacy 2020", "tff 2019", "disagg 2019", "legacy 2019", "tff 2018", "disagg 2018", "legacy 2018", "tff 2017", "disagg 2017", "legacy 2017", "tff 2016", "disagg 2016", "legacy 2016", "tff 2015", "
- `22:36:37` held: {"disagg": {"years_held": 21, "rows": 187587, "first_report": "2006-06-13", "newest_report": "2026-11-17", "years_missing": []}, "legacy": {"years_held": 41, "rows": 292665, "first_report": "1986-01-15", "newest_report": "2026-11-17", "years_missing": []}, "tff": {"years_held": 21, "rows": 47517, "first_report": "2006-06-13", "newest_report": "2026-11-17", "years_missing": []}}
- `22:36:37` ✅ the bank is whole: 83 year-files, each in the warehouse at the size its manifest says (83 of 83), every year equal to the CFTC's own count (True), newest report 2026-11-17
- `22:36:37` ✅ the first bank's two files and summary are written as before, the summary now carrying the history's state
## 4. The desk

- `22:36:37` before: no desk document
- `22:36:37` ONE-OFF RUN of justhodl-cot-extremes-scanner started 22:36:37 UTC with {"mode": "audit_refresh"} (it cannot notify)
- `22:37:18` the run took about 40 s
- `22:37:26`   Duration: 30620.90 ms Billed Duration: 31060 ms Memory Size: 2048 MB Max Memory Used: 931 MB Init Duration: 438.88 ms XRAY TraceId: 1-6b0b5775-5172826c549246c97c147fc5 Se
## 5. What is live

- `22:37:26` ✅ the desk document: cot-desk.v1 3.0.0, report 2026-11-17 (11 days old), built 2026-11-28T22:36:38
- `22:37:26` ✅ 378 markets, 62 leaders, 53 with a banked price, 51 with what followed counted
- `22:37:26` ✅ every net position is its longs less its shorts (2646 group readings)
- `22:37:26` summary: {"role": "spec", "window": "3y", "leaders": 62, "leaders_ranked": 60, "high": ["6S", "MFS"], "low": ["NG", "6E", "SI", "KC", "LE", "HE", "MME", "PL", "DC"], "flipped": [], "markets": 378, "markets_ranked": 299}
- `22:37:26` the dollar bet: {"date": "2026-11-17", "usd": 33975169639, "p": {"1y": 73.1, "3y": 88.5, "5y": 93.1, "10y": 94.2, "all": 89.6}, "d1": 3.0}
- `22:37:27` ✅ one document per market in the warehouse (378 of 378)
- `22:37:27` ✅ the v2 publication is written from the warehouse: 36 contracts, statuses {'stale_report': 36}, source: The warehouse's CFTC bank (data/warm/cftc/history/); status LOADED
- `22:37:27` v2 ranks are withheld by its own 10-day rule while the newest report is 11 days old; they return with the next report
- `22:37:27` ✅ read from outside as the page reads it: https://justhodl.ai/data/cot-desk.json -> cot-desk.v1
- `22:37:28` ✅ read from outside as the page reads it: https://justhodl.ai/data/cot-desk/13874A.json -> cot-market.v1
- `22:37:28` ✅ LIVE: the bank holds every report by year, the desk is built from it, the schedules follow the CFTC's publication

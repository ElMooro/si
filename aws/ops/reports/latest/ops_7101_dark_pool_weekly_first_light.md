# 7101 - dark pools, FINRA's weekly file: first light, 2026-11-30T17:21+00:00

**Status:** success  
**Duration:** 369.3s  
**Finished:** 2026-11-30T17:27:24+00:00  

## Data

| as_of | failed_checks | ran | stocks | weeks |
|---|---|---|---|---|
| {"T1": "2026-11-09", "T2": "2026-10-26", "OTCE": null} | 0 | 2026-11-30T17:25:44+00:00 | 14754 | 51 |

## Log
## The function, its code, its schedule

- `17:21:15` justhodl-dark-pool-weekly: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T16:58:27
- `17:21:16` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'dp_build.py']
- `17:21:16` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `17:21:16` ✅ the function and justhodl-dark-pool-weekly-daily cron(17 3 * * ? *) (UTC, target justhodl-dark-pool-weekly) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `17:21:16` ✅ manifest uploaded: 1055 entries + justhodl-dark-pool-weekly-daily cron(17 3 * * ? *); backup backups/schedule-manifest/20261130T172116Z/ in the private bucket
## The first fill, on the runner

- `17:25:44` FINRA lists 2434 weekly files for the listed tiers, newest week {'T1': '2026-11-09', 'T2': '2026-10-26'}; 432 wanted (53 weeks, venues for 4), 432 to ask now
- `17:25:44` asked now: 432 weekly files, 2069892 rows (266 s); not answered or left for the next run: none
- `17:25:44` result: {"ok": true, "skipped": "banked only", "as_of": null, "weeks_kept": 432, "asked_now": 432, "unanswered": 0, "seconds": 266.3}
- `17:25:44` ✅ FINRA's weeks are kept in the warehouse: 432 weekly files (432 asked now, 0 unanswered) in 267 s; no credential used: True
## First light: one run

- `17:25:44` ONE run started by hand at 17:25:44 UTC (HTTP 202)
- `17:27:15` data/dark-pool-weekly.json was written 17:27:13 UTC, 88 s after the start
## What it wrote

- `17:27:23` headline: as of {'T1': '2026-11-09', 'T2': '2026-10-26', 'OTCE': None}; 14754 stocks, 13000 on their tier's newest week; totals 51 weeks; source {"what": "FINRA OTC transparency weekly summary (api.finra.org), kept under data/warm/dark-pool-weekly/weeks/", "finra_updated": "2026-11-30", "rows": {"T1 ATS_W_FIRM": 1735, "T1 ATS_W_SMBL": 134877, "T1 ATS_W_SMBL_FIRM": 234592, "T1 OTC_W_FIRM": 8544, "T1 OTC_W_SMBL": 135335, "T2 ATS_W_FIRM": 1688, "T2 ATS_W_SMBL": 480000, "T2 ATS_W_SMBL_FIRM": 538485, "T2 OTC_W_FIRM": 9113, "T2 OTC_W_SMBL": 525523}, "weeks": 55, "weeks_with_all_market_volume": 53, "weekly_files_kept": 432, "weekly_files_asked_; run 44.6 s
- `17:27:23` ✅ 14754 stocks in the headline and in the whole table; the totals run 51 weeks
- `17:27:23` last six weeks [week, dark pools $bn, other off-exchange $bn, dark pools % of volume, off-exchange %]: [('2026-09-21', 932.1, 1541.3, 18.72, 49.67), ('2026-09-28', 934.2, 1468.6, 18.75, 48.23), ('2026-10-05', 885.7, 1393.5, 18.99, 48.86), ('2026-10-12', 988.8, 1358.5, 20.02, 47.51), ('2026-10-19', 939.8, 1293.6, 20.07, 47.69), ('2026-10-26', 1041.2, 1367.7, 20.09, 46.47)]
- `17:27:23` ✅ NVDA's own page: 53 weeks, the newest 2026-11-09 with $54.2bn in dark pools, 13.77% of its volume
- `17:27:23` ✅ the state holds 432 weekly files and 14756 documents' marks
## The run's own account

- `17:27:24` REPORT RequestId: 72ad36a7-7f54-4644-a33c-05ca7dccafb4	Duration: 88287.60 ms	Billed Duration: 88578 ms	Memory Size: 3008 MB	Max Memory Used: 961 MB	Init Duration: 289.86 ms	
XRAY TraceId: 1-6b0db198-[hex]	SegmentId: e8b266da91764f8b	Sampled: true
- `17:27:24` ✅ no error, timeout or memory failure in its log: []
- `17:27:24` ✅ justhodl-dark-pool-weekly is lit

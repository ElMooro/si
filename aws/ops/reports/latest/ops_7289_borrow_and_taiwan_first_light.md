# ops 7289 - first light of the borrow bank and the Taiwan revenue bank (apply once)

**Status:** failure  
**Duration:** 2095.4s  
**Finished:** 2026-12-07T05:16:43+00:00  

## Error

```
SystemExit: 1
```

## Log
## A. what is deployed

- `04:41:49` justhodl-borrow-bank: code of 2026-12-07T04:40:34; state Active; 512 MB, 300 s
- `04:41:49` ✅ justhodl-borrow-bank: the deployed code is the repository's, byte for byte (lambda_function.py, borrow_parse.py)
- `04:41:49` justhodl-taiwan-revenue: code of 2026-12-07T04:40:50; state Active; 1024 MB, 900 s
- `04:41:49` ✅ justhodl-taiwan-revenue: the deployed code is the repository's, byte for byte (lambda_function.py, tw_parse.py, tw_read.py, tw_chain.py)
- `04:41:49` ✅ schedule justhodl-borrow-bank-daily: cron(40 14 ? * MON-FRI *) ENABLED (America/New_York)
- `04:41:49` ✅ schedule justhodl-taiwan-revenue-daily: cron(30 10 * * ? *) ENABLED (UTC)
## B. the bucket's schedule manifest and engine list

- `04:41:49` ✅ the repository's manifest declares both schedules
- `04:41:50` ✅ the bucket's manifest now declares justhodl-borrow-bank-daily, justhodl-taiwan-revenue-daily; its rules and its other 482 schedules are as they were (previous copy under s3://justhodl-ops-private-857687956942/backups/schedule-manifest/20261207T044149Z/)
- `04:41:51` ✅ the bucket's engine list is the repository's: 952 engines (was 950); gained ['justhodl-borrow-bank', 'justhodl-taiwan-revenue']; no longer named []
## C. the borrow bank, once

- `04:41:57` justhodl-borrow-bank ran 6 s; status 200; function error None
- `04:41:57` returned: {"ok": true, "engine": "justhodl-borrow-bank", "version": "1.0.0", "dry_run": false, "day": "2026-12-04", "files": 18, "bytes": 4603429, "us": {"tickers": 19212, "with_fee": 19078, "fee_median": 1.22, "fee_p90": 17.8689, "fee_p99": 167.0754, "fee_over_10": 3564, "fee_over_50": 770, "fee_over_100": 404, "capped": 769, "under_10k_shares": 3546, "left_out": {"not a ticker": 785, "not in dollars": 255}, "file_time_new_york": "2026-12-06 23:28:13", "file_age_hours": 0.23, "stale": false, "rows_in_file": 20252, "signature": "8f07877bae1759df3ef96aab"}, "sessions_in_month": 1, "objects_written": 22}
- `04:41:57` ✅ the public file was read from inside AWS: 18 files, 19212 tickers in the United States table, 22 objects written
- `04:41:58` ✅ latest is of 2026-12-04: 19212 tickers, file stamped 2026-12-06 23:28:13 New York (0.23 hours before the run), stale False
- `04:41:58` ✅ no ISIN and no FIGI in the three tables
- `04:41:58` ✅ 18 originals kept (1904746 bytes packed), each country's file whole
- `04:41:58` ✅ a stranger is refused every part of the bank: [403]
- `04:41:59` the ten dearest to borrow: ['CHSN 4438% 1000', 'GDHG 2244% 91', 'PLTS 1450% 9000', 'CLRO 999% 35000', 'AHI 958% 75000', 'RZAI 952% 40000', 'MEDS 943% 250000', 'FGL 924% 10000', 'GP 899% 85000', 'JEM 895% 250000']
- `04:41:59` the table: {"tickers": 19212, "with_fee": 19078, "fee_median": 1.22, "fee_p90": 17.8689, "fee_p99": 167.0754, "fee_over_10": 3564, "fee_over_50": 770, "fee_over_100": 404, "capped": 769, "under_10k_shares": 3546, "file_time_new_york": "2026-12-06 23:28:13", "file_age_hours": 0.23, "stale": false, "rows_in_file": 20252, "signature": "8f07877bae1759df3ef96aab"}
## D. the Taiwan revenue bank (first run: every month from 2013)

- `04:55:02` justhodl-taiwan-revenue ran 783 s; status 200; function error None
- `04:55:02` run 1 returned: {"ok": false, "engine": "justhodl-taiwan-revenue", "version": "1.0.0", "dry_run": false, "at": "2026-12-07T04:42:00Z", "taipei_day": "2026-12-07", "requests": 160, "months_changed": ["2026-11", "2026-10", "2026-09", "2026-08", "2026-07", "2026-06", "2026-05", "2026-04", "2026-03", "2026-02", "2026-01", "2025-12"], "months_changed_count": 80, "errors": ["2023-06 sii: HTTPError: HTTP Error 502: Bad Gateway", "2023-05 sii: HTTPError: HTTP Error 502: Bad Gateway"], "months_held": 80, "months_still_to_fetch": 89, "stopped": "out of time with 87 months still to ask", "month": "2026-10", "in_progress": "2026-11", "filed_so_far": 254, "companies": 1990, "document_changed": true, "objects_written": 242}
- `05:09:39` justhodl-taiwan-revenue ran 787 s; status 200; function error None
- `05:09:39` run 2 returned: {"ok": true, "engine": "justhodl-taiwan-revenue", "version": "1.0.0", "dry_run": false, "at": "2026-12-07T04:56:32Z", "taipei_day": "2026-12-07", "requests": 120, "months_changed": ["2023-06", "2023-05", "2020-03", "2020-02", "2020-01", "2019-12", "2019-11", "2019-10", "2019-09", "2019-08", "2019-07", "2019-06"], "months_changed_count": 58, "errors": [], "months_held": 136, "months_still_to_fetch": 31, "stopped": "out of time with 31 months still to ask", "month": "2026-10", "in_progress": "2026-11", "filed_so_far": 254, "companies": 1990, "document_changed": true, "objects_written": 176}
- `05:16:43` justhodl-taiwan-revenue ran 334 s; status 200; function error None
- `05:16:43` run 3 returned: {"ok": true, "engine": "justhodl-taiwan-revenue", "version": "1.0.0", "dry_run": false, "at": "2026-12-07T05:11:09Z", "taipei_day": "2026-12-07", "requests": 66, "months_changed": ["2015-07", "2015-06", "2015-05", "2015-04", "2015-03", "2015-02", "2015-01", "2014-12", "2014-11", "2014-10", "2014-09", "2014-08"], "months_changed_count": 31, "errors": [], "months_held": 167, "months_still_to_fetch": 0, "stopped": null, "month": "2026-10", "in_progress": "2026-11", "filed_so_far": 254, "companies": 1990, "document_changed": true, "objects_written": 97}
- `05:16:43` ✅ every month from 2013 is held after 3 run(s): 167 months, 1990 companies; errors of the last run: []
## E. what was published

- `05:16:43` ✅ data/taiwan-revenue.json: 51,089 bytes, month 2026-10, history from 2013-01, 1990 companies, generated 2026-12-07T05:11:09Z
- `05:16:43` ✅ the hardware chain: 54 of 54 companies read, none filed under another name; not in the files: []
- `05:16:43` ✅ TSMC as the exchange's own feed had it on 2026-12-07: October 2026 NT$586.9bn, October 2025 NT$367.5bn (ops 7287)
- `05:16:43` ✗ the reading could not be checked: KeyError: 'reported'

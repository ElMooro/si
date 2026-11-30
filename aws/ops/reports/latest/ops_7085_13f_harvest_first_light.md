# 7085 - the 13F harvest: first light, 2026-11-30T06:06+00:00

**Status:** success  
**Duration:** 20.2s  
**Finished:** 2026-11-30T06:07:05+00:00  

## Data

| failed_checks | filings | ran | read_now |
|---|---|---|---|
| 0 | 9804 | 2026-11-30T06:06:49+00:00 | 0 |

## Log
## The function, its code, its schedule

- `06:06:45` justhodl-13f-harvest: python3.12, 1536 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T05:48:04
- `06:06:46` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'hv_parse.py']
- `06:06:47` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `06:06:47` ✅ the function and justhodl-13f-harvest-daily cron(23 9 * * ? *) (UTC, target justhodl-13f-harvest) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `06:06:48` ✅ manifest uploaded: 1054 entries + justhodl-13f-harvest-daily cron(23 9 * * ? *); backup backups/schedule-manifest/20261130T060647Z/ in the private bucket
- `06:06:49` before: the backfill's manifest of 2026-11-30T06:01:04+00:00: 9804 filings read, 4230229 rows, 0 left; file sec-datasets/harvest13f/harvest-2026-09-01.zip
## First light: one run

- `06:06:49` ONE run started by hand at 06:06:49 UTC (HTTP 202)
- `06:06:56` data/warm/13f-harvest/manifest.json was written 06:06:53 UTC, 3 s after the start
## What it wrote

- `06:07:04` manifest: {"engine": "justhodl-13f-harvest", "version": "1.0.0", "schema": "13f-harvest.v1", "generated_at": "2026-11-30T06:06:52+00:00", "first_day": "2026-09-01", "after_data_set": "01jun2026-31aug2026_form13f.zip", "file": "sec-datasets/harvest13f/harvest-2026-09-01.zip", "filings_in_index": 9804, "filings_read": 9804, "rows": 4230229, "left_to_read": 0, "not_holdings_reports": 0, "newest_filing_day": "2026-11-27", "by_quarter": {"2026-09-30": {"filings": 8991, "filers": 8875}, "2026-06-30": {"filings": 192, "filers": 180}, "2026-03-31": {"filings": 102, "filers": 94}, "2025-12-31": {"filings": 83, "filers": 80}, "2025-09-30": {"filings": 52, "filers": 50}, "2025-06-30": {"filings": 41, "filers": 40}, "2025-03-31": {"filings": 42, "filers": 41}, "2024-12-31": {"filings": 40, "filers": 36}}, "read_now": 0, "rows_now": 0, "not_read_now": {}, "throttled": false, "run_seconds": 2.0, "dry_run": false, "file_bytes": 104306617}
- `06:07:04` ✅ the function's own run: 0 filings read now (0 rows), 9804 on file, 0 left; in 2.0 s
- `06:07:04` ✅ the file (104.3 MB) and the bank's state agree; 9804 filings accounted for
- `06:07:04` by quarter: {'2026-09-30': {'filings': 8991, 'filers': 8875}, '2026-06-30': {'filings': 192, 'filers': 180}, '2026-03-31': {'filings': 102, 'filers': 94}, '2025-12-31': {'filings': 83, 'filers': 80}, '2025-09-30': {'filings': 52, 'filers': 50}, '2025-06-30': {'filings': 41, 'filers': 40}, '2025-03-31': {'filings': 42, 'filers': 41}, '2024-12-31': {'filings': 40, 'filers': 36}}
- `06:07:04` ✅ the September quarter: 8875 managers' reports on file
- `06:07:04` ✅ the published manifest holds counts and dates, no identifier
## The run's own account

- `06:07:05` REPORT RequestId: bcbd413d-3e6d-4526-ac56-4bc8262b9169	Duration: 2057.69 ms	Billed Duration: 2389 ms	Memory Size: 1536 MB	Max Memory Used: 211 MB	Init Duration: 330.39 ms	
XRAY TraceId: 1-6b0d1279-14cfaffa66c82cf3545193f1	SegmentId: 4848e8121c32d8e7	Sampled: true
- `06:07:05` ✅ no error, timeout or memory failure in its log: []
- `06:07:05` ✅ the 13F harvest is lit: 9804 filings on file, the newest filed 2026-11-27

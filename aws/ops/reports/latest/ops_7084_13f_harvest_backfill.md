# 7084 - the 13F harvest: backfill on the runner, 2026-11-30T05:39+00:00

**Status:** success  
**Duration:** 1335.7s  
**Finished:** 2026-11-30T06:01:22+00:00  

## Data

| failed_checks | file_mb | filings | left | rows | seconds | september_managers |
|---|---|---|---|---|---|---|
| 0 | 104.3 | 9804 | 0 | 4230229 | 1328 | 8875 |

## Log
## 1. Reading

- `06:01:15` form index 2026 Q3: 182 holdings reports filed since 2026-09-01 (47.2 MB)
- `06:01:15` form index 2026 Q4: 9622 holdings reports filed since 2026-09-01 (29.3 MB)
- `06:01:15` holdings reports filed since 2026-09-01: 9804; read already 0; to read 9804
- `06:01:15` read now: 9804 filings, 4230229 rows, 2212 MB, in 1317 s; left for the next run 0; not read {}
- `06:01:15` sec-datasets/harvest13f/harvest-2026-09-01.zip written: 104.3 MB, 9804 filings
- `06:01:15` result: {"ok": true, "engine": "justhodl-13f-harvest", "version": "1.0.0", "schema": "13f-harvest.v1", "generated_at": "2026-11-30T06:01:04+00:00", "first_day": "2026-09-01", "after_data_set": "01jun2026-31aug2026_form13f.zip", "file": "sec-datasets/harvest13f/harvest-2026-09-01.zip", "filings_in_index": 9804, "filings_read": 9804, "rows": 4230229, "left_to_read": 0, "not_holdings_reports": 0, "newest_filing_day": "2026-11-27", "by_quarter": {"2026-09-30": {"filings": 8991, "filers": 8875}, "2026-06-30": {"filings": 192, "filers": 180}, "2026-03-31": {"filings": 102, "filers": 94}, "2025-12-31": {"filings": 83, "filers": 80}, "2025-09-30": {"filings": 52, "filers": 50}, "2025-06-30": {"filings": 41, "filers": 40}, "2025-03-31": {"filings": 42, "filers": 41}, "2024-12-31": {"filings": 40, "filers": 36}}, "by_filing_day": {"2026-11-27": 19, "2026-11-25": 16, "2026-11-24": 13, "2026-11-23": 7, "2026-11-20": 16, "2026-11-19": 33, "2026-11-18": 36, "2026-11-17": 95, "2026-11-16": 1712, "2026-11-13": 1079, "2026-11-12": 790, "2026-11-10": 400, "2026-11-09": 349, "2026-11-06": 316, "2026-11-05": 279, "2026-11-04": 236, "2026-11-03": 299, "2026-11-02": 255, "2026-10-30": 200, "2026-10-29": 192, "2026-10-28": 213, "2026-10-27": 202, "2026-10-26": 203, "2026-10-23": 210, "2026-10-22": 204, "2026-10-21": 219, "2026-10-20": 304, "2026-10-19": 230, "2026-10-16": 235, "2026-10-15": 197}, "read_now": 9804, "rows_now": 4230229, "not_read_now": {}, "throttled": false, "run_seconds": 1328.2, "dry_run": false, "note": "13F-HR and 13F-HR/A filings read from EDGAR as filed, in the layout of the SEC's Form 13F data sets. Values and identifiers are the filers' own.", "file_bytes": 104306617}
- `06:01:15` ✅ the run ended in 1328 s with 450 MB at its peak: 9804 filings read now, 4230229 rows, 0 left to read; throttled False
## 2. The file

- `06:01:16` sec-datasets/harvest13f/harvest-2026-09-01.zip: 104.3 MB, written 2026-11-30 06:01:15; members [('SUBMISSION.tsv', 0.6), ('COVERPAGE.tsv', 0.9), ('INFOTABLE.tsv', 485.0)]
- `06:01:22` submissions 9804 ({'13F-HR/A': 430, '13F-HR': 9374}); quarters {'2026-09-30': 8991, '2026-06-30': 192, '2026-03-31': 102, '2025-12-31': 83, '2025-09-30': 52, '2025-06-30': 41}
- `06:01:22` filers by quarter: {'2026-09-30': 8875, '2026-06-30': 180, '2026-03-31': 94, '2025-12-31': 80, '2025-09-30': 50}
- `06:01:22` ✅ the three tables agree: 9804 submissions, 9804 cover pages, 4230229 holdings rows of 9804 filings; no filing twice, every line has its columns
- `06:01:22` ✅ every holdings row belongs to a submission in the file
- `06:01:22` ✅ the September quarter: 8875 managers' reports on file (8991 filings)
- `06:01:22` ✅ 4230229 holdings rows
- `06:01:22` ✅ the bank's state names this file as written (9804 filings marked read, 0 set aside as not holdings reports)
- `06:01:22` set aside: {}
## 3. Through the institutions engine's own reader

- `06:01:22` the reader lists 9804 holdings reports; originals for 2026-09-30 from 8875 managers (the engine needs 4000 to call a quarter complete)
- `06:01:22` ✅ the September quarter is complete enough for the engine to read it as the quarter: 8875 managers
- `06:01:22` the largest reports of the quarter by rows: [('SHP Wealth Management', 70515, '2026-11-19'), ('Ascentis Independent Advisors', 62836, '2026-11-03'), ('BlackRock, Inc.', 50911, '2026-11-13'), ('MORGAN STANLEY', 45241, '2026-11-13'), ('MORGAN STANLEY', 45240, '2026-11-25'), ('AE Wealth Management LLC', 44439, '2026-11-12'), ('JPMORGAN CHASE & CO', 35990, '2026-11-12'), ('Bank of New York Mellon Corp', 34105, '2026-11-05')]
- `06:01:22` manifest: {"engine": "justhodl-13f-harvest", "version": "1.0.0", "schema": "13f-harvest.v1", "generated_at": "2026-11-30T06:01:04+00:00", "first_day": "2026-09-01", "after_data_set": "01jun2026-31aug2026_form13f.zip", "file": "sec-datasets/harvest13f/harvest-2026-09-01.zip", "filings_in_index": 9804, "filings_read": 9804, "rows": 4230229, "left_to_read": 0, "not_holdings_reports": 0, "newest_filing_day": "2026-11-27", "by_quarter": {"2026-09-30": {"filings": 8991, "filers": 8875}, "2026-06-30": {"filings": 192, "filers": 180}, "2026-03-31": {"filings": 102, "filers": 94}, "2025-12-31": {"filings": 83, "filers": 80}, "2025-09-30": {"filings": 52, "filers": 50}, "2025-06-30": {"filings": 41, "filers": 40}, "2025-03-31": {"filings": 42, "filers": 41}, "2024-12-31": {"filings": 40, "filers": 36}}, "read_now": 9804, "rows_now": 4230229, "not_read_now": {}, "throttled": false, "run_seconds": 1328.2, "dry_run": false, "file_bytes": 104306617}
- `06:01:22` ✅ the published manifest holds counts and dates, no identifier
- `06:01:22` ✅ the harvest is in the warehouse: 9804 filings, 4230229 rows; the September quarter from 8875 managers

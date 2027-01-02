# 7083 - the 13F harvest: dry run, 2026-11-30T05:28+00:00

**Status:** success  
**Duration:** 33.6s  
**Finished:** 2026-11-30T05:29:13+00:00  

## Data

| failed_checks | index | read | rows | seconds |
|---|---|---|---|---|
| 0 | 9804 | 72 | 292162 | 29 |

## Log
## 1. The form index since the data sets end

- `05:28:40` the newest 13F data set in the warehouse: 01jun2026-31aug2026_form13f.zip; a harvest starts 2026-09-01
- `05:28:40` form index 2026 Q3: 182 holdings reports filed since 2026-09-01 (47.2 MB)
- `05:28:40` form index 2026 Q4: 9622 holdings reports filed since 2026-09-01 (29.3 MB)
- `05:28:40` holdings reports since 2026-09-01: 9804 ({'13F-HR/A': 430, '13F-HR': 9374}); by filing month {'2026-09': 182, '2026-10': 3672, '2026-11': 5950}; filers 8892; newest filed 2026-11-27
- `05:28:40` ✅ the index lists 9804 holdings reports filed since 2026-09-01
## 2. Filings read as filed

- `05:29:09` form index 2026 Q3: 182 holdings reports filed since 2026-09-01 (47.2 MB)
- `05:29:09` form index 2026 Q4: 9622 holdings reports filed since 2026-09-01 (29.3 MB)
- `05:29:09` holdings reports filed since 2026-09-01: 9804; read already 0; to read 9804
- `05:29:09` read now: 72 filings, 292162 rows, 155 MB, in 29 s; left for the next run 9732; not read {}
- `05:29:09` result: {"ok": true, "engine": "justhodl-13f-harvest", "version": "1.0.0", "schema": "13f-harvest.v1", "generated_at": "2026-11-30T05:29:09+00:00", "first_day": "2026-09-01", "after_data_set": "01jun2026-31aug2026_form13f.zip", "file": "sec-datasets/harvest13f/harvest-2026-09-01.zip", "filings_in_index": 9804, "filings_read": 72, "rows": 292162, "left_to_read": 9732, "not_holdings_reports": 0, "newest_filing_day": "2026-11-25", "by_quarter": {"2026-09-30": {"filings": 12, "filers": 11}, "2026-06-30": {"filings": 31, "filers": 30}, "2026-03-31": {"filings": 8, "filers": 8}, "2025-12-31": {"filings": 5, "filers": 5}, "2025-09-30": {"filings": 5, "filers": 5}, "2025-06-30": {"filings": 2, "filers": 2}, "2025-03-31": {"filings": 2, "filers": 2}, "2024-12-31": {"filings": 1, "filers": 1}}, "by_filing_day": {"2026-11-25": 1, "2026-11-16": 4, "2026-11-13": 3, "2026-11-12": 5, "2026-09-22": 1, "2026-09-10": 4, "2026-09-09": 9, "2026-09-08": 3, "2026-09-04": 11, "2026-09-03": 4, "2026-09-02": 21, "2026-09-01": 6}, "read_now": 72, "rows_now": 292162, "not_read_now": {}, "throttled": false, "run_seconds": 28.9, "dry_run": true, "note": "13F-HR and 13F-HR/A filings read from EDGAR as filed, in the layout of the SEC's Form 13F data sets. Values and identifiers are the filers' own."}
- `05:29:09`   {"manager": "CITADEL ADVISORS LLC", "form": "13F-HR/A", "filed": "2026-09-02", "period": "2026-06-30", "rows": 16122, "report": "13F HOLDINGS REPORT", "amended": "Y"}
- `05:29:09`   {"manager": "STATE STREET CORP", "form": "13F-HR/A", "filed": "2026-09-22", "period": "2026-06-30", "rows": 4261, "report": "13F HOLDINGS REPORT", "amended": "Y"}
- `05:29:09`   {"manager": "RENAISSANCE TECHNOLOGIES LLC", "form": "13F-HR", "filed": "2026-11-12", "period": "2026-09-30", "rows": 3151, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "NORGES BANK", "form": "13F-HR/A", "filed": "2026-11-12", "period": "2025-09-30", "rows": 1516, "report": "13F HOLDINGS REPORT", "amended": "Y"}
- `05:29:09`   {"manager": "JANE STREET GROUP, LLC", "form": "13F-HR", "filed": "2026-11-12", "period": "2026-09-30", "rows": 14764, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "JPMORGAN CHASE & CO", "form": "13F-HR", "filed": "2026-11-12", "period": "2026-09-30", "rows": 35990, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "STATE STREET CORP", "form": "13F-HR", "filed": "2026-11-12", "period": "2026-09-30", "rows": 4310, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "NORGES BANK", "form": "13F-HR", "filed": "2026-11-13", "period": "2026-09-30", "rows": 1, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "BlackRock, Inc.", "form": "13F-HR", "filed": "2026-11-13", "period": "2026-09-30", "rows": 50911, "report": "13F COMBINATION REPORT", "amended": "N"}
- `05:29:09`   {"manager": "MORGAN STANLEY", "form": "13F-HR", "filed": "2026-11-13", "period": "2026-09-30", "rows": 45241, "report": "13F COMBINATION REPORT", "amended": "N"}
- `05:29:09`   {"manager": "Berkshire Hathaway Inc", "form": "13F-HR", "filed": "2026-11-16", "period": "2026-09-30", "rows": 89, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:09`   {"manager": "Bridgewater Associates, LP", "form": "13F-HR", "filed": "2026-11-16", "period": "2026-09-30", "rows": 974, "report": "13F HOLDINGS REPORT", "amended": "N"}
- `05:29:10` ✅ 72 filings read in 29 s (0.40 s a filing through the gate of 6 a second), 292162 rows, peak memory 584 MB; not read: {}
- `05:29:10`   BlackRock, Inc.                              13F-HR    filed 2026-11-13 for 2026-09-30:  50911 rows, $6791.6bn as filed (13F COMBINATION REPORT)
- `05:29:10`   MORGAN STANLEY                               13F-HR    filed 2026-11-13 for 2026-09-30:  45241 rows, $1955.9bn as filed (13F COMBINATION REPORT)
- `05:29:10`   MORGAN STANLEY                               13F-HR/A  filed 2026-11-25 for 2026-09-30:  45240 rows, $1946.3bn as filed (13F COMBINATION REPORT)
- `05:29:10`   JPMORGAN CHASE & CO                          13F-HR    filed 2026-11-12 for 2026-09-30:  35990 rows, $1842.9bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   BANK OF AMERICA CORP /DE/                    13F-HR    filed 2026-11-16 for 2026-09-30:  18416 rows, $1558.9bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   CITADEL ADVISORS LLC                         13F-HR    filed 2026-11-16 for 2026-09-30:  16527 rows, $899.6bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   CITADEL ADVISORS LLC                         13F-HR/A  filed 2026-09-02 for 2026-06-30:  16122 rows, $875.0bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   JANE STREET GROUP, LLC                       13F-HR    filed 2026-11-12 for 2026-09-30:  14764 rows, $1194.3bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   M&T Bank Corp                                13F-HR/A  filed 2026-09-04 for 2026-03-31:  13689 rows, $30.5bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   STATE STREET CORP                            13F-HR    filed 2026-11-12 for 2026-09-30:   4310 rows, $3435.6bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   STATE STREET CORP                            13F-HR/A  filed 2026-09-22 for 2026-06-30:   4261 rows, $3383.3bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   Parkside Financial Bank & Trust              13F-HR    filed 2026-09-04 for 2026-06-30:   4143 rows, $1.5bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   Allianz Asset Management GmbH                13F-HR/A  filed 2026-09-02 for 2026-06-30:   3981 rows, $123.1bn as filed (13F HOLDINGS REPORT)
- `05:29:10`   RENAISSANCE TECHNOLOGIES LLC                 13F-HR    filed 2026-11-12 for 2026-09-30:   3151 rows, $73.4bn as filed (13F HOLDINGS REPORT)
- `05:29:10` quarters of the filings read: {'2026-06-30': 31, '2026-09-30': 12, '2025-09-30': 5, '2026-03-31': 8, '2025-12-31': 5, '2022-12-31': 1, '2001-06-30': 1, '2001-03-31': 1, '2000-12-31': 1, '2000-09-30': 1, '2000-06-30': 1, '2025-06-30': 2, '2024-12-31': 1, '2025-03-31': 2}; rows whose identifier is not nine characters: 0 of 292162
- `05:29:10` ✅ Berkshire's September-quarter report as filed: 89 rows, $304.2bn
- `05:29:10` ✅ every line has its table's columns; 0 of 292162 rows carry a short identifier, kept as filed
## 3. Through the institutions engine's own reader

- `05:29:13` the reader: {'window': 'harvest-2026-09-01.zip', 'filings': 72, 'rows': 292162, 'rows_without_identifier': 0}; the file would be 6.6 MB zipped for these 72 filings
- `05:29:13` ✅ it reads the harvest as it reads the SEC's own file: 72 filings, 292162 rows (0 without a nine-character identifier are left out by it)
- `05:29:13` ✅ every filing has its manager's name: (72, 72)
- `05:29:13` largest holdings by the filers' own names: [('NVIDIA CORPORATION', 40, '$1371bn'), ('APPLE INC', 48, '$1248bn'), ('ALPHABET INC', 46, '$996bn'), ('MICROSOFT CORP', 51, '$972bn'), ('ISHARES TR', 43, '$932bn'), ('AMAZON COM INC', 41, '$624bn')]
## 4. A whole backfill

- `05:29:13` to read: 9804 filings. At 6 a second the requests alone take 27 minutes; the filings read here averaged 4058 rows (the largest managers were read first: the average over all filers is far lower).
- `05:29:13` the SEC's own data set of a quarter holds about 3.8 million rows in about 80 MB zipped: a harvest of the quarter is that size

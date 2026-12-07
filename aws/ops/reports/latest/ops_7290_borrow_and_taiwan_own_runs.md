# ops 7290 - the borrow bank and the Taiwan revenue bank on their own schedules, 2026-12-07 05:18 UTC

**Status:** success  
**Duration:** 2.2s  
**Finished:** 2026-12-07T05:18:06+00:00  

## Data

| failed |
|---|
| 0 |

## Log
- `05:18:04` schedule justhodl-borrow-bank-daily: cron(40 14 ? * MON-FRI *) ENABLED (America/New_York)
- `05:18:04` schedule justhodl-taiwan-revenue-daily: cron(30 10 * * ? *) ENABLED (UTC)
## 1. the borrow bank

- `05:18:05`    12-07 04:41:57 [borrow-bank] {"ok":true,"engine":"justhodl-borrow-bank","version":"1.0.0","dry_run":false,"day":"2026-12-04","files":18,"bytes":4603429,"us":{"tickers":19212,"with_fee":19078,"fee_median":1.22,"fee_p90":17.8689,"fee_p99":167.0754,"fee_over_10":3564,"fee_over_50":770,"fee_over_100":404,"capped":769,"under_10k_shares":3546,"left_out":{"not a ticker":785,"not in dollars":255},"file_time_new_york":"2026-12-06 23:28:13","file_age_hours":0.23,"stale":false,"rows_in_file":20252,"signature":"8f07877bae1759df3ef96aab"},"sessions_in_month":1,"objects_written":22}
- `05:18:05`    12-07 04:41:57 Duration: 5888.57 ms Duration: 5997 ms Max Memory Used: 124 MB
- `05:18:05` ✅ no run of the last three days ended in an error (1 runs)
- `05:18:05` days held: 1, from 2026-12-04 to 2026-12-04; the last five: ['2026-12-04']
- `05:18:05` ✅ latest is of 2026-12-04: 19212 tickers, file stamped 2026-12-06 23:28:13 New York, 0.23 hours before the run; sessions held 1
- `05:18:05` largest one-session moves in the fee (points, ticker, fee now): []
- `05:18:05` the table: {"tickers": 19212, "with_fee": 19078, "fee_median": 1.22, "fee_p90": 17.8689, "fee_p99": 167.0754, "fee_over_10": 3564, "fee_over_50": 770, "fee_over_100": 404, "capped": 769, "under_10k_shares": 3546, "file_time_new_york": "2026-12-06 23:28:13", "file_age_hours": 0.23, "stale": false, "rows_in_file": 20252}
- `05:18:05` ✅ a stranger is still refused the bank: [403]
## 2. the Taiwan revenue bank

- `05:18:06`    12-07 04:55:02 [taiwan-revenue] {"ok":false,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T04:42:00Z","taipei_day":"2026-12-07","requests":160,"months_changed":["2026-11","2026-10","2026-09","2026-08","2026-07","2026-06","2026-05","2026-04","2026-03","2026-02","2026-01","2025-12"],"months_changed_count":80,"errors":["2023-06 sii: HTTPError: HTTP Error 502: Bad Gateway","2023-05 sii: HTTPError: HTTP Error 502: Bad Gateway"],"months_held":80,"months_still_to_fetch":89,"stopped":"out of time with 87 months still to ask","month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":242,"chain":{"companies":54,"medi
- `05:18:06`    12-07 04:55:02 Duration: 783050.08 ms Duration: 783212 ms Max Memory Used: 118 MB
- `05:18:06`    12-07 05:09:39 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T04:56:32Z","taipei_day":"2026-12-07","requests":120,"months_changed":["2023-06","2023-05","2020-03","2020-02","2020-01","2019-12","2019-11","2019-10","2019-09","2019-08","2019-07","2019-06"],"months_changed_count":58,"errors":[],"months_held":136,"months_still_to_fetch":31,"stopped":"out of time with 31 months still to ask","month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":176,"chain":{"companies":54,"median_yoy":65.12,"median_yoy_3_months_ago":56.97,"growing":53,"at_record":27},"checks":{"name_differs":[],"not
- `05:18:06`    12-07 05:09:39 Duration: 787058.48 ms Duration: 787059 ms Max Memory Used: 122 MB
- `05:18:06`    12-07 05:16:43 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T05:11:09Z","taipei_day":"2026-12-07","requests":66,"months_changed":["2015-07","2015-06","2015-05","2015-04","2015-03","2015-02","2015-01","2014-12","2014-11","2014-10","2014-09","2014-08"],"months_changed_count":31,"errors":[],"months_held":167,"months_still_to_fetch":0,"stopped":null,"month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":97,"chain":{"companies":54,"median_yoy":65.12,"median_yoy_3_months_ago":56.97,"growing":53,"at_record":27},"checks":{"name_differs":[],"not_in_the_files":[]}}
- `05:18:06`    12-07 05:16:43 Duration: 333810.40 ms Duration: 333811 ms Max Memory Used: 123 MB
- `05:18:06` ✅ no run of the last three days crashed or ran out of time (3 runs)
- `05:18:06` state of 2026-12-07T05:11:09Z: 167 months with both markets, from 2013-01 to 2026-11
- `05:18:06` ✅ the reading: 51,089 bytes, generated 2026-12-07T05:11:09Z, month 2026-10, history from 2013-01, 54 chain companies
- `05:18:06` month being filed: 2026-11, 254 of about 1990 filed; chain companies filed: [('2317', 'Hon Hai (Foxconn)', 49.33, '2026-12-07'), ('2408', 'Nanya Technology', 365.43, '2026-12-07'), ('2344', 'Winbond', 253.67, '2026-12-07'), ('2383', 'Elite Material', 226.14, '2026-12-07'), ('2303', 'UMC', 17.5, '2026-12-07'), ('2379', 'Realtek', 55.15, '2026-12-07'), ('3665', 'BizLink', 68.88, '2026-12-07'), ('8046', 'Nan Ya PCB', 89.22, '2026-12-07'), ('6274', 'Taiwan Union Technology', 111.94, '2026-12-07'), ('6213', 'ITEQ', 113.24, '2026-12-07'), ('3189', 'Kinsus', 55.4, '2026-12-07'), ('3324', 'Auras Technology', 71.32, '2026-12-07'), ('5274', 'Aspeed', 150.69, '2026-12-07')]
- `05:18:06` the chain together: {"companies": 54, "revenue": 4420498466, "yoy": 65.95, "yoy_3m": 65.81, "quickening": 9.41, "growing_pct": 98.1}; pulse {"companies": 54, "median_yoy": 65.12, "median_yoy_3_months_ago": 56.97, "growing": 53, "at_record": 27}
- `05:18:06` ✅ a visitor can read the reading

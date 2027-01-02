# ops 7290 - the borrow bank and the Taiwan revenue bank on their own schedules, 2026-12-07 20:14 UTC

**Status:** success  
**Duration:** 4.3s  
**Finished:** 2026-12-07T20:14:11+00:00  

## Data

| failed |
|---|
| 0 |

## Log
- `20:14:07` schedule justhodl-borrow-bank-daily: cron(40 14 ? * MON-FRI *) ENABLED (America/New_York)
- `20:14:07` schedule justhodl-taiwan-revenue-daily: cron(30 10 * * ? *) ENABLED (UTC)
## 1. the borrow bank

- `20:14:09`    12-07 04:41:57 [borrow-bank] {"ok":true,"engine":"justhodl-borrow-bank","version":"1.0.0","dry_run":false,"day":"2026-12-04","files":18,"bytes":4603429,"us":{"tickers":19212,"with_fee":19078,"fee_median":1.22,"fee_p90":17.8689,"fee_p99":167.0754,"fee_over_10":3564,"fee_over_50":770,"fee_over_100":404,"capped":769,"under_10k_shares":3546,"left_out":{"not a ticker":785,"not in dollars":255},"file_time_new_york":"2026-12-06 23:28:13","file_age_hours":0.23,"stale":false,"rows_in_file":20252,"signature":"8f07877bae1759df3ef96aab"},"sessions_in_month":1,"objects_written":22}
- `20:14:09`    12-07 04:41:57 Duration: 5888.57 ms Duration: 5997 ms Max Memory Used: 124 MB
- `20:14:09`    12-07 19:40:16 [borrow-bank] {"ok":true,"engine":"justhodl-borrow-bank","version":"1.0.0","dry_run":false,"day":"2026-12-07","files":18,"bytes":3405948,"us":{"tickers":17503,"with_fee":17347,"fee_median":1.6611,"fee_p90":19.5233,"fee_p99":178.755,"fee_over_10":3595,"fee_over_50":742,"fee_over_100":383,"capped":300,"under_10k_shares":4118,"left_out":{"not a ticker":700,"not in dollars":157},"file_time_new_york":"2026-12-07 14:37:38","file_age_hours":0.04,"stale":false,"rows_in_file":18360,"signature":"1638abc71be2bd0036cb7aa1"},"sessions_in_month":2,"objects_written":22}
- `20:14:09`    12-07 19:40:16 Duration: 6788.65 ms Duration: 6922 ms Max Memory Used: 126 MB
- `20:14:09` ✅ no run of the last three days ended in an error (2 runs)
- `20:14:10` days held: 2, from 2026-12-04 to 2026-12-07; the last five: ['2026-12-04', '2026-12-07']
- `20:14:10` ✅ latest is of 2026-12-07: 17503 tickers, file stamped 2026-12-07 14:37:38 New York, 0.04 hours before the run; sessions held 2
- `20:14:10` largest one-session moves in the fee (points, ticker, fee now): [(-4103.0, 'CHSN', 335.4969), (2162.7, 'GDHG', 4406.9048), (-384.6, 'QXL', 336.1718), (377.3, 'VGAS', 757.3705), (-309.6, 'JEM', 585.209), (305.1, 'SXTC', 382.257), (-266.3, 'NUTR', 44.7128), (243.0, 'FDVS', 302.7153), (-234.2, 'NXAT', 477.3659), (224.6, 'CIIT', 738.2663)]
- `20:14:10` the table: {"tickers": 17503, "with_fee": 17347, "fee_median": 1.6611, "fee_p90": 19.5233, "fee_p99": 178.755, "fee_over_10": 3595, "fee_over_50": 742, "fee_over_100": 383, "capped": 300, "under_10k_shares": 4118, "file_time_new_york": "2026-12-07 14:37:38", "file_age_hours": 0.04, "stale": false, "rows_in_file": 18360}
- `20:14:10` ✅ a stranger is still refused the bank: [403]
## 2. the Taiwan revenue bank

- `20:14:11`    12-07 04:55:02 [taiwan-revenue] {"ok":false,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T04:42:00Z","taipei_day":"2026-12-07","requests":160,"months_changed":["2026-11","2026-10","2026-09","2026-08","2026-07","2026-06","2026-05","2026-04","2026-03","2026-02","2026-01","2025-12"],"months_changed_count":80,"errors":["2023-06 sii: HTTPError: HTTP Error 502: Bad Gateway","2023-05 sii: HTTPError: HTTP Error 502: Bad Gateway"],"months_held":80,"months_still_to_fetch":89,"stopped":"out of time with 87 months still to ask","month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":242,"chain":{"companies":54,"medi
- `20:14:11`    12-07 04:55:02 Duration: 783050.08 ms Duration: 783212 ms Max Memory Used: 118 MB
- `20:14:11`    12-07 05:09:39 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T04:56:32Z","taipei_day":"2026-12-07","requests":120,"months_changed":["2023-06","2023-05","2020-03","2020-02","2020-01","2019-12","2019-11","2019-10","2019-09","2019-08","2019-07","2019-06"],"months_changed_count":58,"errors":[],"months_held":136,"months_still_to_fetch":31,"stopped":"out of time with 31 months still to ask","month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":176,"chain":{"companies":54,"median_yoy":65.12,"median_yoy_3_months_ago":56.97,"growing":53,"at_record":27},"checks":{"name_differs":[],"not
- `20:14:11`    12-07 05:09:39 Duration: 787058.48 ms Duration: 787059 ms Max Memory Used: 122 MB
- `20:14:11`    12-07 05:16:43 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T05:11:09Z","taipei_day":"2026-12-07","requests":66,"months_changed":["2015-07","2015-06","2015-05","2015-04","2015-03","2015-02","2015-01","2014-12","2014-11","2014-10","2014-09","2014-08"],"months_changed_count":31,"errors":[],"months_held":167,"months_still_to_fetch":0,"stopped":null,"month":"2026-10","in_progress":"2026-11","filed_so_far":254,"companies":1990,"document_changed":true,"objects_written":97,"chain":{"companies":54,"median_yoy":65.12,"median_yoy_3_months_ago":56.97,"growing":53,"at_record":27},"checks":{"name_differs":[],"not_in_the_files":[]}}
- `20:14:11`    12-07 05:16:43 Duration: 333810.40 ms Duration: 333811 ms Max Memory Used: 123 MB
- `20:14:11`    12-07 10:30:52 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-07T10:30:01Z","taipei_day":"2026-12-07","requests":4,"months_changed":["2026-11","2026-10"],"months_changed_count":2,"errors":[],"months_held":167,"months_still_to_fetch":0,"stopped":null,"month":"2026-10","in_progress":"2026-11","filed_so_far":520,"companies":1990,"document_changed":true,"objects_written":9,"chain":{"companies":54,"median_yoy":65.12,"median_yoy_3_months_ago":56.97,"growing":53,"at_record":25},"checks":{"name_differs":[],"not_in_the_files":[]}}
- `20:14:11`    12-07 10:30:52 Duration: 51395.85 ms Duration: 51572 ms Max Memory Used: 118 MB
- `20:14:11` ✅ no run of the last three days crashed or ran out of time (4 runs)
- `20:14:11` state of 2026-12-07T10:30:01Z: 167 months with both markets, from 2013-01 to 2026-11
- `20:14:11` ✅ the reading: 53,291 bytes, generated 2026-12-07T10:30:01Z, month 2026-10, history from 2013-01, 54 chain companies
- `20:14:11` month being filed: 2026-11, 520 of about 1990 filed; chain companies filed: [('2317', 'Hon Hai (Foxconn)', 49.33, '2026-12-07'), ('2356', 'Inventec', 63.23, '2026-12-07'), ('2376', 'Gigabyte', 104.86, '2026-12-07'), ('2408', 'Nanya Technology', 365.43, '2026-12-07'), ('2345', 'Accton Technology', 106.61, '2026-12-07'), ('2344', 'Winbond', 253.67, '2026-12-07'), ('2383', 'Elite Material', 226.14, '2026-12-07'), ('2303', 'UMC', 17.5, '2026-12-07'), ('3017', 'Asia Vital Components', 38.82, '2026-12-07'), ('2379', 'Realtek', 55.15, '2026-12-07'), ('2395', 'Advantech', 97.54, '2026-12-07'), ('3665', 'BizLink', 68.88, '2026-12-07'), ('3034', 'Novatek', 26.42, '2026-12-07'), ('6239', 'Powertech', 28.82, '2026-12-07'), ('3443', 'Global Unichip', 118.52, '2026-12-07'), ('2337', 'Macronix', 226.49, '2026-12-07'), ('8046', 'Nan Ya PCB', 89.22, '2026-12-07'), ('6274', 'Taiwan Union Technology', 111.94, '2026-12-07'), ('6213', 'ITEQ', 113.24, '2026-12-07'), ('3189', 'Kinsus', 55.4, '2026-12-07'), ('2360', 'Chroma ATE', 108.61, '2026-12-07'), ('2059', 'King Slide Works', 174.58, '2026-12-07'), ('2449', 'King Yuan Electronics', 35.77, '2026-12-07'), ('3324', 'Auras Technology', 71.32, '2026-12-07'), ('3653', 'Jentech Precision', 103.93, '2026-12-07'), ('5274', 'Aspeed', 150.69, '2026-12-07'), ('6515', 'WinWay Technology', 87.89, '2026-12-07'), ('3529', 'eMemory', 9.74, '2026-12-07')]
- `20:14:11` the chain together: {"companies": 54, "revenue": 4420498466, "yoy": 65.95, "yoy_3m": 65.81, "quickening": 9.41, "growing_pct": 98.1}; pulse {"companies": 54, "median_yoy": 65.12, "median_yoy_3_months_ago": 56.97, "growing": 53, "at_record": 25}
- `20:14:11` ✅ a visitor can read the reading

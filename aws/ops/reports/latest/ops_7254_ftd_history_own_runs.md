# ops 7254 - the fails archive's bank and the desk engine at their own runs (read only)

**Status:** success  
**Duration:** 2.9s  
**Finished:** 2026-12-06T17:17:23+00:00  

## Data

| failures | last | level |
|---|---|---|
| 0 | 2026-11-13 | normal |

## Log
## 1. their runs of the last 30 hours

- `17:17:21`     12-06 17:04:38 [sec-ftd-history] {"ok": true, "engine": "justhodl-sec-ftd-history", "version": "1.0.0", "dry_run": false, "advertised": 439, "held": 439, "banked_now": 0, "fetched_now": 0, "asked": 1, "partial": false, "complete": true, "first": "2004-03-22", "last": "2026-11-13", "dates": 5659, "missing_half_months": []}
- `17:17:21` justhodl-sec-ftd-history: runs ['12-06 17:04:38 4 s 98 MB']
- `17:17:21` ✅ justhodl-sec-ftd-history: no failure line
- `17:17:22` justhodl-fails-to-deliver: runs ['12-05 14:10:42 19 s 700 MB', '12-06 14:10:41 17 s 694 MB', '12-06 17:04:57 18 s 619 MB']
- `17:17:22` ✅ justhodl-fails-to-deliver: no failure line
## 2. what the bank holds

- `17:17:23` state updated 2026-12-06T17:04:38Z: 439 of 439 advertised banked, partial False, superseded []; newest files [('cnsfails202610a.zip', '2026-10-01', '2026-10-14', '2026-12-06T16:23'), ('cnsfails202610b.zip', '2026-10-15', '2026-10-30', '2026-12-06T16:23'), ('cnsfails202611a.zip', '2026-11-02', '2026-11-13', '2026-12-06T16:23')]
- `17:17:23` ✅ the table: 5,659 dates to 2026-11-13, 439 archives, complete, stamped 0.2 hours ago
## 3. what the desk publishes of it

- `17:17:23` ✅ the record: 5,659 dates to 2026-11-13, written 0.2 hours ago by the run that wrote the desk (engine 1.3.0); level normal; late False
- `17:17:23` newest date 2026-11-13: 1,491 failing 10,000 shares or more; the month's level 1121.3 = 0.98x normal, rank 69, normal; above normal: none
## 4. the freshness monitor

- `17:17:23` monitor report generated 2026-12-06T07:59:47; rows naming these documents: 1
- `17:17:23`     {"key": "data/fails-to-deliver.json", "status": "FRESH", "age_h": 17.79, "artifact_age_h": 17.79, "source_age_h": 17.79, "max_age_h": 26.0, "size": 172817, "n_top_level": 19, "last_modified": "2026-12-05T14:10:43+00:00", "source_generated_at": "2026-12-05T14:10:23.873616+00:00", "validated": true, "

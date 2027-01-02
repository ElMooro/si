# ops 17107 - v1.7.1: the governor's own answer

**Status:** success  
**Duration:** 716.9s  
**Finished:** 2026-12-24T04:14:51+00:00  

## Data

| ok | version |
|---|---|
| True | 1.7.1 |

## Log
- `04:12:20` governor 1.7.1, stage NORMAL; storage_selftest ok=True, access log readable
- `04:13:35` 2026-12-22: how=written, would hold ['justhodl-search-library']; the old rule: ['justhodl-symdir']; read {"log_files": 731381, "parts": 16, "read": 3000, "total_files": 306618, "total_gb": 17.15, "secs": 74.3}; note None; ion: 75504.60 ms	Billed Duration: 75505 ms	Memory Size: 512 MB	Max Memory Used: 232 MB	
- `04:13:35`     justhodl-search-library                  engine    153,903 files added of   153,903 writes,     3.3 GB,  50%: hold
- `04:13:35`     github-actions-justhodl                  user       25,117 files added of    35,459 writes,     1.7 GB,   8%: below 20%
- `04:13:35`     justhodl-dark-pool-weekly                engine     12,674 files added of    12,674 writes,     0.1 GB,   4%: below 20%
- `04:13:35`     justhodl-symdir                          engine      9,713 files added of     9,713 writes,     1.7 GB,   3%: below 20%
- `04:13:35`     justhodl-ownership-feed                  engine      8,581 files added of     8,581 writes,     0.0 GB,   3%: below 20%
- `04:13:35`     justhodl-etf-holdings                    engine      8,363 files added of     8,363 writes,     0.1 GB,   3%: below 20%
- `04:14:50` 2026-12-23: how=written, would hold ['justhodl-search-library']; the old rule: ['justhodl-symdir']; read {"log_files": 686690, "parts": 16, "read": 3000, "total_files": 321690, "total_gb": 10.06, "secs": 74.5}; note None; ion: 75031.55 ms	Billed Duration: 75032 ms	Memory Size: 512 MB	Max Memory Used: 279 MB	
- `04:14:50`     justhodl-search-library                  engine    198,838 files added of   198,838 writes,     3.5 GB,  62%: hold
- `04:14:50`     github-actions-justhodl                  user       15,449 files added of    30,897 writes,     1.7 GB,   5%: below 20%
- `04:14:50`     justhodl-smart-money-footprints          engine     10,285 files added of    10,285 writes,     0.0 GB,   3%: below 20%
- `04:14:50`     justhodl-etf-holdings                    engine      9,179 files added of    11,015 writes,     0.1 GB,   3%: below 20%
- `04:14:50`     justhodl-polygon-fx-regime               engine      8,562 files added of     8,562 writes,     0.2 GB,   3%: below 20%
- `04:14:50`     justhodl-ownership-feed                  engine      6,983 files added of     6,983 writes,     0.0 GB,   2%: below 20%
- `04:14:51` storage_check (dry): {"day": "2026-12-22", "prev": "2026-12-21", "gb": 1523.505, "prev_gb": 1507.851, "objects": 13940265, "delta_gb": 15.65, "delta_pct": 1.04, "delta_objects": 570339, "level": "warn", "reason": "growth +15.7 GB (+1.0%), +570339 objects over 2026-12-22"}
- `04:14:51` held engines: [["ecb-data-daily-updater", null, "2026-12-11T04:38:53.552838+00:00"], ["google-trends-agent", null, "2026-12-11T04:38:51.910946+00:00"], ["justhodl-event-coordinator", 431.7289, "2026-10-20T19:42:48.856487+00:00"], ["justhodl-miss-calibrator", 1551.2815, "2026-10-20T19:42:48.856487+00:00"], ["justhodl-tv-bars", 0.46347, "2026-12-16T02:07:37.664209+00:00"], ["ofrapi", null, "2026-10-20T20:55:54.35
- `04:14:51` ✅ the governor itself names the engine that wrote the files on both days; nothing was held by this run

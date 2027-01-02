# ops 17108 - v1.7.2: the governor's own answer

**Status:** success  
**Duration:** 165.3s  
**Finished:** 2026-12-24T04:23:28+00:00  

## Data

| ok | version |
|---|---|
| True | 1.7.2 |

## Log
- `04:21:05` batch delete lines by shape: {".OBJECT (key) - 204 - - - read=True": 13000}
- `04:21:09` governor 1.7.2, stage NORMAL; storage_selftest ok=True, access log readable
- `04:22:17` 2026-12-22: how=written, would hold ['justhodl-search-library']; the old rule: ['justhodl-symdir']; read {"log_files": 731381, "parts": 16, "read": 3000, "total_files": 421469, "total_gb": 11.75, "secs": 66.4}; note None; ion: 67483.45 ms	Billed Duration: 67484 ms	Memory Size: 512 MB	Max Memory Used: 238 MB	
- `04:22:17`     justhodl-search-library                  engine    283,570 files added of   283,570 writes,     3.5 GB,  67%: hold
- `04:22:17`     github-actions-justhodl                  user       24,781 files added of    37,998 writes,     1.4 GB,   6%: below 20%
- `04:22:17`     justhodl-dark-pool-weekly                engine     15,738 files added of    15,738 writes,     0.1 GB,   4%: below 20%
- `04:22:17`     justhodl-etf-holdings                    engine     11,651 files added of    11,651 writes,     0.2 GB,   3%: below 20%
- `04:22:17`     justhodl-smart-money-footprints          engine      9,040 files added of     9,040 writes,     0.0 GB,   2%: below 20%
- `04:22:17`     justhodl-symdir                          engine      6,192 files added of     6,473 writes,     1.2 GB,   2%: below 20%
- `04:23:28` 2026-12-23: how=written, would hold ['justhodl-search-library']; the old rule: ['justhodl-symdir']; read {"log_files": 686690, "parts": 16, "read": 3000, "total_files": 509809, "total_gb": 13.42, "secs": 70.5}; note None; ion: 70838.78 ms	Billed Duration: 70839 ms	Memory Size: 512 MB	Max Memory Used: 281 MB	
- `04:23:28`     justhodl-search-library                  engine    395,428 files added of   395,428 writes,     4.6 GB,  78%: hold
- `04:23:28`     github-actions-justhodl                  user       21,610 files added of    37,046 writes,     2.1 GB,   4%: below 20%
- `04:23:28`     justhodl-etf-holdings                    engine     11,533 files added of    15,377 writes,     0.2 GB,   2%: below 20%
- `04:23:28`     justhodl-stock-compare                   engine      7,899 files added of     7,899 writes,     0.0 GB,   2%: below 20%
- `04:23:28`     justhodl-ownership-feed                  engine      6,821 files added of     6,821 writes,     0.0 GB,   1%: below 20%
- `04:23:28`     justhodl-smart-money-footprints          engine      5,324 files added of     5,324 writes,     0.0 GB,   1%: below 20%
- `04:23:28` storage_check (dry): {"day": "2026-12-22", "prev": "2026-12-21", "gb": 1523.505, "prev_gb": 1507.851, "objects": 13940265, "delta_gb": 15.65, "delta_pct": 1.04, "delta_objects": 570339, "level": "warn", "reason": "growth +15.7 GB (+1.0%), +570339 objects over 2026-12-22"}
- `04:23:28` held engines: [["ecb-data-daily-updater", null, "2026-12-11T04:38:53.552838+00:00"], ["google-trends-agent", null, "2026-12-11T04:38:51.910946+00:00"], ["justhodl-event-coordinator", 431.7289, "2026-10-20T19:42:48.856487+00:00"], ["justhodl-miss-calibrator", 1551.2815, "2026-10-20T19:42:48.856487+00:00"], ["justhodl-tv-bars", 0.46347, "2026-12-16T02:07:37.664209+00:00"], ["ofrapi", null, "2026-10-20T20:55:54.35
- `04:23:28` ✅ the governor itself names the engine that wrote the files on both days; nothing was held by this run

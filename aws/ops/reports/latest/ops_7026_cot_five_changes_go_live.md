# 7026 - the five COT changes go live, 2026-11-29T01:22+00:00

**Status:** success  
**Duration:** 327.8s  
**Finished:** 2026-11-29T01:27:40+00:00  

## Data

| bank_runs | failed_checks | report_date |
|---|---|---|
| 1 | 0 | 2026-11-17 |

## Log
## 1. The deployed code

- `01:22:13` justhodl-cftc-full-datasets: 1024 MB / 900 s, modified 2026-11-29T01:19:22; carries its mark and nothing else needed: True; every source file equals the repository's: True
- `01:22:13` justhodl-cot-extremes-scanner: 2048 MB / 420 s, modified 2026-11-29T01:19:50; carries its mark and ['cot_calendar.py']: True; every source file equals the repository's: True
- `01:22:14` cftc-futures-positioning-agent: 512 MB / 120 s, modified 2026-11-29T01:18:19; carries its mark and ['cftc_bank_read.py']: True; every source file equals the repository's: True
- `01:22:14` justhodl-cot-tracker: 512 MB / 300 s, modified 2026-11-29T01:20:45; carries its mark and ['cftc_bank_read.py', 'cot_universe.py']: True; every source file equals the repository's: True
- `01:22:15` justhodl-cot-feed: 512 MB / 300 s, modified 2026-11-29T01:20:18; carries its mark and ['cftc_bank_read.py']: True; every source file equals the repository's: True
- `01:22:15` justhodl-crypto-cot: 256 MB / 60 s, modified 2026-11-29T01:21:16; carries its mark and ['cftc_bank_read.py']: True; every source file equals the repository's: True
- `01:22:15` ✅ all six functions run the committed code: {'justhodl-cftc-full-datasets': True, 'justhodl-cot-extremes-scanner': True, 'cftc-futures-positioning-agent': True, 'justhodl-cot-tracker': True, 'justhodl-cot-feed': True, 'justhodl-crypto-cot': True}
## 2. The bank: the combined reports and the index of markets

- `01:22:16` before: {"version": "2.0.0", "phase": "STEADY", "generated_at": "2026-11-28T22:33:16+00:00", "newest_report": "2026-11-17", "years_missing": 0, "markets_index": null}
- `01:22:16` ONE-OFF RUN 1 of justhodl-cftc-full-datasets started 01:22:16 UTC (asynchronous; watched through its manifest)
- `01:26:38`    about 263 s; its own report: {"at": "2026-11-29T01:22:17+00:00", "dry_run": false, "empty": [], "failed": [], "not_reached": 0, "planned": 80, "pulled": ["tff_combined 2026", "disagg_combined 2026", "legacy_combined 2026", "tff_combined 2025", "disagg_combined 2025", "legacy_combined 2025", "tff_combined 2024", "disagg_combined 2024", "legacy_combined 2024", "tff_combined 2023", "disagg_combined 2023", "legacy_combined 2023", "tff_combined 2022", "disagg_combined 2022", "legacy_combined 2022", "tff_combined 2021", "disagg_c
- `01:26:45`    Duration: 251675.61 ms Billed Duration: 252187 ms Memory Size: 1024 MB Max Memory Used: 596 MB Init Duration: 510.84 ms XRAY TraceId: 1-6b0b7e48-223dac3965630a8d0ba40e97 
- `01:26:46` held: {"disagg": {"years_held": 21, "rows": 187587, "first_report": "2006-06-13", "newest_report": "2026-11-17"}, "disagg_combined": {"years_held": 21, "rows": 193765, "first_report": "2006-06-13", "newest_report": "2026-11-17"}, "legacy": {"years_held": 41, "rows": 292665, "first_report": "1986-01-15", "newest_report": "2026-11-17"}, "legacy_combined": {"years_held": 32, "rows": 281898, "first_report": "1995-03-21", "newest_report": "2026-11-17"}, "tff": {"years_held": 21, "rows": 47517, "first_report": "2006-06-13", "newest_report": "2026-11-17"}, "tff_combined": {"years_held": 21, "rows": 47571, "first_report": "2006-06-13", "newest_report": "2026-11-17"}}
- `01:26:46` ✅ the bank is whole: six reports, 157 year-files each in the warehouse at the size its manifest says (157), every year equal to the CFTC's own count, newest report 2026-11-17, 204.5 MB gzipped
- `01:26:46` ✅ the index of markets is in the warehouse: {'disagg': 663, 'disagg_combined': 693, 'legacy': 965, 'legacy_combined': 955, 'tff': 149, 'tff_combined': 150} markets by report; it knows three-month Eurodollars last reported on 2023-06-13
## 3. Five schedules, after the bank

- `01:26:46` cftc-cot-weekly-update before: cron(48 6 * * ? *) | ENABLED | targets ['cftc-futures-positioning-agent']
- `01:26:46` ✅ cftc-cot-weekly-update: applied -> now cron(57 21 * * ? *) | ENABLED | targets ['cftc-futures-positioning-agent']
- `01:26:47` crypto-cot-sched before: cron(0 21 * * ? *) | ENABLED | targets ['justhodl-crypto-cot']
- `01:26:47` ✅ crypto-cot-sched: applied -> now cron(59 21 * * ? *) | ENABLED | targets ['justhodl-crypto-cot']
- `01:26:47` cot-feed-daily before: cron(45 11 * * ? *) | ENABLED | targets ['justhodl-cot-feed']
- `01:26:47` ✅ cot-feed-daily: applied -> now cron(4 22 * * ? *) | ENABLED | targets ['justhodl-cot-feed']
- `01:26:47` justhodl-cot-tracker-weekly before: cron(1 22 ? * FRI *) | ENABLED | targets ['justhodl-cot-tracker']
- `01:26:48` ✅ justhodl-cot-tracker-weekly: applied -> now cron(6 22 * * ? *) | ENABLED | targets ['justhodl-cot-tracker']
- `01:26:48` justhodl-cftc-deep-view-sched before: cron(0 21 ? * FRI,SAT *) | ENABLED | targets ['justhodl-cftc-deep-view']
- `01:26:48` ✅ justhodl-cftc-deep-view-sched: applied -> now cron(12 22 * * ? *) | ENABLED | targets ['justhodl-cftc-deep-view']
- `01:26:49` ✅ the declaration (live bucket and repository) names the five new times: ['patched', 'patched', 'patched', 'patched', 'patched']
## 4. The positioning agent's cache, from the bank

- `01:26:49` before: cached_at 2026-11-29T01:11:30.319006Z, 29 contracts, read from: warehouse CFTC bank (data/warm/cftc/history/)
- `01:26:49` the cache is already built from the bank: no run
- `01:26:49` ✅ the agent's cache holds 29 contracts read from the bank, every one on the report of ['2026-11-17'] (cached 2026-11-29T01:11:30.319006Z)
## 5. The COT desk engine 3.1.0

- `01:26:49` before: {"version": "3.0.0", "report_date": "2026-11-17", "generated_at": "2026-11-28T22:36:38.560190+00:00"}
- `01:26:49` ONE-OFF RUN of justhodl-cot-extremes-scanner started 01:26:49 UTC with {"mode": "audit_refresh"} (it cannot notify)
- `01:27:31`    about 42 s
- `01:27:39`    Duration: 37303.92 ms Billed Duration: 37854 ms Memory Size: 2048 MB Max Memory Used: 927 MB Init Duration: 549.36 ms XRAY TraceId: 1-6b0b7f59-12e57452031554551c231c47 Se
## 6. What is live

- `01:27:40` ✅ the desk: version 3.1.0 on the report of 2026-11-17, 378 markets, 62 leaders, every leader with a price; built 2026-11-29T01:26:50.716268+00:00
- `01:27:40` ✅ seven leaders are priced by a named stand-in (MFS, MME, SR1, SR3, TN, UB, ZW), and none of them has a dollar figure taken from it
- `01:27:40`    next report: positions of 2026-11-24, due 2026-11-30 (moved by Thanksgiving Day); this one is current for 13 days
- `01:27:40` ✅ the first publication: {'ok': 35, 'stale_report': 1}; the report is 12 days old and current for 13, so its ranks are published; every row names when the next report is due; notification SUPPRESSED_AUDIT_REFRESH
- `01:27:40`    extremes in it: [('6E', 0.4, 'low'), ('NG', 0.8, 'low'), ('ZB', 95.4, 'high')]; clusters: []
- `01:27:40`    what followed: 60 leaders counted; 31 of their horizon figures hold a window with a roll or a dislocation, marked
- `01:27:40`    justhodl-cot-tracker: not invoked; screener/cot-latest.json was last written 2026-11-27 22:01 UTC - its own run on the bank is tomorrow evening
- `01:27:40`    justhodl-cot-feed: not invoked; data/cot-feed.json was last written 2026-11-28 11:48 UTC - its own run on the bank is tomorrow evening
- `01:27:40`    justhodl-crypto-cot: not invoked; data/crypto-cot.json was last written 2026-11-28 21:00 UTC - its own run on the bank is tomorrow evening
- `01:27:40`    justhodl-cftc-deep-view: not invoked; data/cftc-deep-view.json was last written 2026-11-28 21:00 UTC - its own run on the bank is tomorrow evening
- `01:27:40` ✅ LIVE: the bank holds six reports and an index of markets; five schedules follow it; the agent's cache and the COT desk are built from it

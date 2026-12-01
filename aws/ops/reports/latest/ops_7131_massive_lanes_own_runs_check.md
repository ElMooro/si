# 7131 - the chart's daily candles and the forming bar after their deploys, 2026-12-01T17:05+00:00 (read-only)

**Status:** success  
**Duration:** 4.3s  
**Finished:** 2026-12-01T17:06:02+00:00  

## Data

| failed_checks | read_only |
|---|---|
| 0 | True |

## Log
## justhodl-polygon-today (today's forming bar)

- `17:05:58` ✅ justhodl-polygon-today holds the repo's 1 modules, byte for byte (code changed 12-01 17:02, 512 MB, 60 s)
- `17:06:00` runs since the deploy: 1 (first 17:05, last 17:05); seconds [2.2]; memory [139] MB
- `17:06:00` what they said: version 1.1.0 on 1, wrote on 1; hosts ['https://api.massive.com']; from the stand-in 0; not written because []
- `17:06:00` the last one: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T17:05:29+00:00", "ny_time": "2026-12-01 12:05", "delay_minutes": 15, "host": "https://api.massive.com", "snapshot_status": "OK", "n_tickers": 13286, "n_forming": 11333, "n_stale": 0, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:50:30+00:00", "n": 11333, "seconds": 2.1}
- `17:06:00` ✅ no error or timeout in its log since the deploy: []
- `17:06:00` the manifest: version 1.1.0, session 2026-12-01, as of 2026-12-01T16:50:30+00:00, written 0 minutes ago, 11333 names, host https://api.massive.com, stand-in None, 2.10 s
- `17:06:00` ✅ it runs as 1.1.0 and writes the forming bars every five minutes
- `17:06:00` ✅ Massive answered, so the stand-in was not used: host https://api.massive.com
- `17:06:00` ✅ 11333 names carry today's bar
## justhodl-tv-bars (the chart's daily candles)

- `17:06:01` ✅ justhodl-tv-bars holds the repo's 2 modules, byte for byte (code changed 12-01 16:45, 1024 MB, 600 s)
- `17:06:01` the bank's last append: {"at": "2026-11-30T22:54:32+00:00", "through": "2026-11-30", "dates": ["2026-11-30"], "holidays_or_unavailable": [], "calls": 1, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 286, "failed": 0, "skipped": 0, "gap_older_than_window": 6}
- `17:06:01` last bar of its US names: {'2026-10-12': 1, '2026-10-30': 1, '2026-11-03': 1, '2026-11-30': 290}
- `17:06:02` runs since the deploy (ended, seconds, MB): []
- `17:06:02` ✅ no error or timeout in its log since the deploy: []
- `17:06:02` the append has not run since the deploy (it runs Mon-Fri 22:52 UTC): run this op again after it
- `17:06:02` ✅ both lanes are as they should be; nothing was started or changed

# 7131 - the chart's daily candles and the forming bar after their deploys, 2026-12-01T23:12+00:00 (read-only)

**Status:** success  
**Duration:** 10.6s  
**Finished:** 2026-12-01T23:12:12+00:00  

## Data

| failed_checks | read_only |
|---|---|
| 0 | True |

## Log
## justhodl-polygon-today (today's forming bar)

- `23:12:02` ✅ justhodl-polygon-today holds the repo's 1 modules, byte for byte (code changed 12-01 17:02, 512 MB, 60 s)
- `23:12:10` runs since the deploy: 59 (first 17:05, last 21:55); seconds [2.1, 2.2, 4.7]; memory [145, 146] MB
- `23:12:10` what they said: version 1.1.0 on 59, wrote on 59; hosts ['https://api.massive.com']; from the stand-in 0; not written because []
- `23:12:10` the last one: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T21:55:28+00:00", "ny_time": "2026-12-01 16:55", "delay_minutes": 15, "host": "https://api.massive.com", "snapshot_status": "OK", "n_tickers": 13287, "n_forming": 12650, "n_stale": 0, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T21:40:28+00:00", "n": 12650, "seconds": 1.88}
- `23:12:10` ✅ no error or timeout in its log since the deploy: []
- `23:12:11` the manifest: version 1.1.0, session 2026-12-01, as of 2026-12-01T21:40:28+00:00, written 77 minutes ago, 12650 names, host https://api.massive.com, stand-in None, 1.88 s
- `23:12:11` ✅ it runs as 1.1.0 and writes the forming bars
- `23:12:11` ✅ Massive answered, so the stand-in was not used: host https://api.massive.com
- `23:12:11` ✅ 12650 names carry today's bar
## justhodl-tv-bars (the chart's daily candles)

- `23:12:11` ✅ justhodl-tv-bars holds the repo's 2 modules, byte for byte (code changed 12-01 16:45, 1024 MB, 600 s)
- `23:12:11` the bank's last append: {"at": "2026-12-01T22:54:32+00:00", "through": "2026-12-01", "dates": ["2026-12-01"], "holidays_or_unavailable": [], "calls": 1, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 286, "failed": 0, "skipped": 0, "gap_older_than_window": 6, "from_warehouse": [], "from_stand_in": [], "massive_refused": null, "waiting_for_the_warehouse": []}
- `23:12:11` last bar of its US names: {'2026-10-30': 1, '2026-11-03': 1, '2026-11-30': 4, '2026-12-01': 286}
- `23:12:12` runs since the deploy (ended, seconds, MB): [('12-01 22:54', 101.2, 125)]
- `23:12:12` ✅ no error or timeout in its log since the deploy: []
- `23:12:12` ✅ the append ran with v1.4 at 12-01 22:54: through 2026-12-01, 286 names appended, from the warehouse [], from the stand-in [], Massive asked 1 time(s), refused None, waiting []
- `23:12:12` ✅ the bank's US names end on 2026-12-01
- `23:12:12` ✅ both lanes are as they should be; nothing was started or changed

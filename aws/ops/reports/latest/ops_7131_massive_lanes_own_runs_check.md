# 7131 - the chart's daily candles and the forming bar after their deploys, 2026-12-01T17:04+00:00 (read-only)

**Status:** failure  
**Duration:** 6.0s  
**Finished:** 2026-12-01T17:04:35+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | read_only |
|---|---|
| 1 | True |

## Log
## justhodl-polygon-today (today's forming bar)

- `17:04:30` ✅ justhodl-polygon-today holds the repo's 1 modules, byte for byte (code changed 12-01 17:02, 512 MB, 60 s)
- `17:04:32` runs since the deploy: 0 (first [], last []); seconds []; memory [] MB
- `17:04:32` what they said: version 1.1.0 on 0, wrote on 0; hosts []; from the stand-in 0; not written because []
- `17:04:32` ✅ no error or timeout in its log since the deploy: []
- `17:04:32` the manifest: version 1.0.0, session 2026-12-01, as of 2026-12-01T16:45:28+00:00, written 4 minutes ago, 11317 names, host https://api.massive.com, stand-in None, 1.93 s
- `17:04:32` ✗ it runs as 1.1.0 and writes the forming bars every five minutes
- `17:04:32` ✅ Massive answered, so the stand-in was not used: host https://api.massive.com
- `17:04:32` ✅ 11317 names carry today's bar
## justhodl-tv-bars (the chart's daily candles)

- `17:04:33` ✅ justhodl-tv-bars holds the repo's 2 modules, byte for byte (code changed 12-01 16:45, 1024 MB, 600 s)
- `17:04:34` the bank's last append: {"at": "2026-11-30T22:54:32+00:00", "through": "2026-11-30", "dates": ["2026-11-30"], "holidays_or_unavailable": [], "calls": 1, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 286, "failed": 0, "skipped": 0, "gap_older_than_window": 6}
- `17:04:34` last bar of its US names: {'2026-10-12': 1, '2026-10-30': 1, '2026-11-03': 1, '2026-11-30': 290}
- `17:04:35` runs since the deploy (ended, seconds, MB): []
- `17:04:35` ✅ no error or timeout in its log since the deploy: []
- `17:04:35` the append has not run since the deploy (it runs Mon-Fri 22:52 UTC): run this op again after it

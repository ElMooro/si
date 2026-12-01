# 7129 - the chart's daily candles from the warehouse: rehearsal of justhodl-tv-bars v1.4 (read-only)

**Status:** failure  
**Duration:** 193.4s  
**Finished:** 2026-12-01T16:35:02+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | names | read_only |
|---|---|---|
| 1 | 286 | True |

## Log
- `16:31:50` the bank's index: 309 names, 292 of them US listings the append serves; its last append: {"at": "2026-11-30T22:54:32+00:00", "through": "2026-11-30", "dates": ["2026-11-30"], "holidays_or_unavailable": [], "calls": 1, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 286, "failed": 0, "skipped": 0, "gap_older_than_window": 6}
- `16:31:50` last bar of the US names: {'2026-10-12': 1, '2026-10-30': 1, '2026-11-03': 1, '2026-11-30': 286}
- `16:31:50` the two newest sessions and what the warehouse holds for them: [('2026-11-27', 12448, 'polygon-aggs:daily-adjusted'), ('2026-11-30', 12651, 'polygon-aggs:daily-adjusted')]
- `16:31:50` ✅ the warehouse holds Massive's own whole-market file for the bank's newest session and the one before
- `16:32:35` names whose bank ends with those two sessions: 286 of 286 current (read in 44 s)
- `16:32:35` ✗ the rehearsal has 286 names to take two sessions off
- `16:32:35` who wrote those bars in the bank: {'polygon-aggs:daily-adjusted': 572}
## A. Massive refuses; the warehouse holds Massive's own files

- `16:33:19` the run said: {"ok": true, "mode": "polygon-append", "at": "2026-12-01T16:33:19+00:00", "through": "2026-11-30", "dates": ["2026-11-27", "2026-11-30"], "holidays_or_unavailable": ["2026-11-26"], "calls": 0, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 572, "failed": 0, "skipped": 0, "gap_older_than_window": 6, "from_warehouse": ["2026-11-27", "2026-11-30"], "from_stand_in": [], "massive_refused": null, "waiting_for_the_warehouse": []}
- `16:33:22` A: 286 of 286 names got both sessions back; identical to the bank's bars 16, prices within 0.1% on 286, volume within 2% on 281; labels {'polygon-aggs:daily-adjusted': 572}; without them []
- `16:33:22` ✅ Massive was not asked at all: both sessions were in the warehouse
- `16:33:22` ✅ the sessions put back from the warehouse are the bars the bank holds (286 of 286 within 0.1%, 16 identical)
- `16:33:22` ✅ each bar carries Massive's label, as before: {'polygon-aggs:daily-adjusted': 572}
- `16:33:22` ✅ the run says where each session came from
## B. a day without Massive: the stand-in's file is what the warehouse holds for the newest session

- `16:33:22` ✅ the stand-in keeps its own build of 2026-11-30
- `16:34:10` the run said: {"ok": true, "mode": "polygon-append", "at": "2026-12-01T16:34:10+00:00", "through": "2026-11-30", "dates": ["2026-11-27", "2026-11-30"], "holidays_or_unavailable": ["2026-11-26"], "calls": 0, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 572, "failed": 0, "skipped": 0, "gap_older_than_window": 6, "from_warehouse": ["2026-11-27", "2026-11-30"], "from_stand_in": ["2026-11-30"], "massive_refused": null, "waiting_for_the_warehouse": []}
- `16:34:13` B: 286 of 286 names got both sessions back; identical to the bank's bars 0, prices within 0.1% on 283, volume within 2% on 253; labels {'polygon-aggs:daily-adjusted': 286, 'fmp-eod-bulk:stand-in': 286}; without them []
- `16:34:16` ✅ Massive was not asked; the newest session came from the stand-in
- `16:34:16` ✅ 286 of 286 names get the newest session from the stand-in (FMP's file lacks a few names a day)
- `16:34:16` ✅ the stand-in's bar is within 0.1% of the bar the bank holds on 283 of 286 names (volume within 2% on 253)
- `16:34:16` ✅ the stand-in's bars say so: {'polygon-aggs:daily-adjusted': 286, 'fmp-eod-bulk:stand-in': 286}
- `16:34:16` names the stand-in could not give the newest session: []
## C. the newest session is not in the warehouse and Massive refuses

- `16:35:00` the run said: {"ok": true, "mode": "polygon-append", "at": "2026-12-01T16:35:00+00:00", "through": "2026-11-30", "dates": ["2026-11-27"], "holidays_or_unavailable": ["2026-11-26"], "calls": 1, "symbols_needing": 286, "appended_symbols": 286, "appended_rows": 286, "failed": 0, "skipped": 0, "gap_older_than_window": 6, "from_warehouse": ["2026-11-27"], "from_stand_in": [], "massive_refused": "ProviderDenied", "waiting_for_the_warehouse": ["2026-11-30"]}
- `16:35:02` ✅ Massive was asked once for the session that is not there, refused, and the run says it waits for the warehouse
- `16:35:02` ✅ the session before it was appended (286 names) and nothing was written past it
- `16:35:02` ✅ the index is written as before and says nothing of the key
- `16:35:02` objects read from the warehouse: 14; written: 0 (kept in memory: 287)

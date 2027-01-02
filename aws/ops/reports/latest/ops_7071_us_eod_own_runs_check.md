# 7071 - the US end-of-day stand-in's own runs, 2026-12-01T16:03+00:00 (read-only)

**Status:** success  
**Duration:** 8.2s  
**Finished:** 2026-12-01T16:03:13+00:00  

## Data

| failed_checks | newest | own_runs | stands_in_for |
|---|---|---|---|
| 0 | 2026-11-30 | 2 | 0 |

## Log
## justhodl-us-eod

- `16:03:06` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T01:31:19, 1024 MB, 300 s)
- `16:03:07` ✅ justhodl-us-eod-daily: cron(44 2 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:03:12` every run since first light (ended, seconds, memory): [('11-30 01:22:53', 128.2, '193 of 1024 MB'), ('11-30 02:44:43', 10.4, '149 of 1024 MB'), ('12-01 02:44:45', 12.3, '147 of 1024 MB')]
- `16:03:12` ✅ since first light: 2 runs of its own, all on its schedule at 02:44 UTC, one a day (2 were due): {'2026-11-30': 1, '2026-12-01': 1}
- `16:03:12` ✅ its own runs fit: [(10.4, 149), (12.3, 147)]
- `16:03:12` 11-30 02:44 it said: [us-eod] {"version": "1.0.1", "dry_run": false, "sessions_due": ["2026-11-27", "2026-11-25", "2026-11-24"], "stands_in_for": [], "fmp": {"whole_market_files_asked": 1, "mb_on_the_wire": 3.96}, "seconds": 10.3}
- `16:03:12` 12-01 02:44 it said: [us-eod] {"version": "1.0.1", "dry_run": false, "sessions_due": ["2026-11-30", "2026-11-27", "2026-11-25"], "stands_in_for": [], "fmp": {"whole_market_files_asked": 1, "mb_on_the_wire": 3.75}, "seconds": 12.2}
- `16:03:12` ✅ no error, timeout or memory failure in its log: []
- `16:03:12` all its runs so far: 151 GB-seconds, about $0.0025 of Lambda time
- `16:03:12` the manifest: version 1.0.1, generated 2026-12-01T02:44:32+00:00, newest session 2026-11-30, stands in for [], no session ['2026-11-26'], last run {'fmp': {'whole_market_files_asked': 1, 'mb_on_the_wire': 3.75}, 'seconds': 12.2}
- `16:03:12` ✅ 2026-11-30: 12680 names; 12427 of Massive's 12653 tickers (98.21% of names, 99.839% of dollars); close within 0.1% on 99.19%; volume ratio 0.9999; asked by name 32, answered 0: {'no row of that session': 32}
- `16:03:12` ✅ 2026-11-27: 12556 names; 12238 of Massive's 12450 tickers (98.30% of names, 99.874% of dollars); close within 0.1% on 98.95%; volume ratio 1.0; asked by name 43, answered 0: None
- `16:03:12` ✅ 2026-11-25: 12729 names; 12401 of Massive's 12616 tickers (98.30% of names, 99.923% of dollars); close within 0.1% on 98.73%; volume ratio 1.0; asked by name 45, answered 0: None
- `16:03:12` ✅ 2026-11-24: 12830 names; 12439 of Massive's 12630 tickers (98.49% of names, 99.918% of dollars); close within 0.1% on 98.84%; volume ratio 1.0; asked by name 46, answered 0: {'no row of that session': 46}
- `16:03:13` Massive's folder, newest sessions (session, whose, written): [('2026-11-20', "Massive's own", '11-21 02:29'), ('2026-11-23', "Massive's own", '11-24 02:29'), ('2026-11-24', "Massive's own", '11-25 02:29'), ('2026-11-25', "Massive's own", '11-26 02:29'), ('2026-11-27', "Massive's own", '11-28 02:29'), ('2026-11-30', "Massive's own", '12-01 02:29')]
- `16:03:13` ✅ every stand-in in Massive's folder is one the manifest names: []
- `16:03:13` ✅ the warehouse holds a whole-market file for each of the last three sessions due (['2026-11-30', '2026-11-27', '2026-11-25']), Massive's own or a stand-in
- `16:03:13` Massive still writes its own file every session (newest 2026-11-30): the stand-in is kept beside it and replaces nothing
- `16:03:13` ✅ the stand-in is as it should be; nothing was started or changed

# 7071 - the US end-of-day stand-in's own runs, 2026-11-30T01:35+00:00 (read-only)

**Status:** success  
**Duration:** 4.0s  
**Finished:** 2026-11-30T01:35:21+00:00  

## Data

| failed_checks | newest | own_runs | stands_in_for |
|---|---|---|---|
| 0 | 2026-11-27 | 0 | 0 |

## Log
## justhodl-us-eod

- `01:35:17` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T01:31:19, 1024 MB, 300 s)
- `01:35:17` ✅ justhodl-us-eod-daily: cron(44 2 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `01:35:20` every run since first light (ended, seconds, memory): [('11-30 01:22:53', 128.2, '193 of 1024 MB')]
- `01:35:20` its first own run is due 2026-11-30 02:44 UTC: nothing of its own to judge yet (the run by hand ended 01:23:00 UTC)
- `01:35:20` ✅ no error, timeout or memory failure in its log: []
- `01:35:20` all its runs so far: 128 GB-seconds, about $0.0021 of Lambda time
- `01:35:20` the manifest: version 1.0.0, generated 2026-11-30T01:20:45+00:00, newest session 2026-11-27, stands in for [], no session ['2026-11-26'], last run {'fmp': {'whole_market_files_asked': 3, 'mb_on_the_wire': 10.52}, 'seconds': 128.1}
- `01:35:20` ✅ 2026-11-27: 12556 names; 12238 of Massive's 12450 tickers (98.30% of names, 99.874% of dollars); close within 0.1% on 98.95%; volume ratio 1.0; asked by name 43, answered 0: None
- `01:35:20` ✅ 2026-11-25: 12729 names; 12401 of Massive's 12616 tickers (98.30% of names, 99.923% of dollars); close within 0.1% on 98.73%; volume ratio 1.0; asked by name 45, answered 0: None
- `01:35:21` Massive's folder, newest sessions (session, whose, written): [('2026-11-19', "Massive's own", '11-20 02:29'), ('2026-11-20', "Massive's own", '11-21 02:29'), ('2026-11-23', "Massive's own", '11-24 02:29'), ('2026-11-24', "Massive's own", '11-25 02:29'), ('2026-11-25', "Massive's own", '11-26 02:29'), ('2026-11-27', "Massive's own", '11-28 02:29')]
- `01:35:21` ✅ every stand-in in Massive's folder is one the manifest names: []
- `01:35:21` ✅ the warehouse holds a whole-market file for each of the last three sessions due (['2026-11-27', '2026-11-25', '2026-11-24']), Massive's own or a stand-in
- `01:35:21` Massive still writes its own file every session (newest 2026-11-27): the stand-in is kept beside it and replaces nothing
- `01:35:21` ✅ the stand-in is as it should be; nothing was started or changed

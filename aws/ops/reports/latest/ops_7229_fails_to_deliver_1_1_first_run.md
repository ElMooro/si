# ops 7229 - the first run of the fails-to-deliver engine 1.1.0 (apply once)

**Status:** success  
**Duration:** 18.3s  
**Finished:** 2026-12-03T18:21:29+00:00  

## Data

| hand_runs | off_scale_dates | prices_set_aside | problems |
|---|---|---|---|
| 1 | 1 | 2 | 0 |

## Log
## A. what is deployed

- `18:21:12` code of 2026-12-03T18:20:15; state Active
- `18:21:12` ✅ the deployed code is the repository's, byte for byte (ftd_build 1.1.0)
## B. one run

- `18:21:29` ran 17 s; status 200; function error None
- `18:21:29` returned: {"ok": true, "version": "1.1.0", "dry_run": false, "as_of": "2026-11-13", "dates": 125, "files_read": 256, "records": 18542, "observations": 720793, "symbols": 18512, "rows": 14058, "read_s": 10.0, "securities": 7583, "usd": 7171339848.31, "desk_bytes": 170590, "table_bytes": 1965237, "history_files": 256, "history_bytes": 11593335, "missing": [], "history_written": 2, "seconds": 16.1}
- `18:21:29` ✅ the run completed as 1.1.0
## C. what changed in what it published

- `18:21:29` ✅ the desk is the new run's (1.1.0, 2026-12-03T18:21:13)
- `18:21:29` prices set aside as misprints: 2: IBDR 2026-06-30 reported at 24235.0; IBDS 2026-06-30 reported at 24220.0
- `18:21:29` ✅ a handful of prices, not a class of them
- `18:21:29` dates whose dollars changed: 2026-06-30 $16.41bn -> $16.12bn
- `18:21:29` ✅ only the dates of those prices moved, each down
- `18:21:29` off the scale in shares: 2026-06-29 at 2,735,347,919; the largest: XOM 320,137,071; GOOG 248,973,807; GOOGL 199,553,357; PG 177,681,901; HBAN 131,873,562; AMD 112,267,093
- `18:21:29` off the scale in usd: 2026-06-29 at $435.23bn; the largest: GOOG $83.33bn; GOOGL $67.33bn; AMD $58.56bn; XOM $43.71bn; PG $26.48bn; QCOM $20.59bn
- `18:21:29` ✅ one date stands off the scale in dollars: 2026-06-29
- `18:21:29` ✅ the latest date reads as it did: 7,583 securities, $7.17bn, threshold-like 13, standing 155
- `18:21:29` ✅ the largest board is unchanged
- `18:21:29` history files written this run: 2 of 256 (only those whose content changed)
- `18:21:29` ✅ 1.1.0 has published: misprinted prices set aside, the off-scale date named

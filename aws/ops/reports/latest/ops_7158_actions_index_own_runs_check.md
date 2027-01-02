# 7158 - the dividends and splits index running by itself, 2026-12-03T04:14+00:00 (read-only)

**Status:** success  
**Duration:** 5.7s  
**Finished:** 2026-12-03T04:15:03+00:00  

## Log
## 1. the code and the schedule

- `04:14:58` ✅ the function holds the repo's 2 modules, byte for byte (2048 MB, 600 s, state Active)
- `04:14:59` ✅ the schedule: ENABLED, cron(40 3 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `04:15:01` runs in all: 2 (the first light by hand + 1 of its own): [('12-02 14:02', 146.0, 1381), ('12-03 03:40', 21.1, 932)]
- `04:15:01`    12-02 14:02 [actions-index] {"version": "1.0.0", "dry_run": false, "listed": 13271, "seconds": 145.8, "sets": {"dividends": {"months_read": 296, "rows": 341497, "with_rows": 7518, "frozen": false, "rows_from_fmp": 0, "changed": 13271, "written": 13271, "refused": null}, "splits": {"months_read": 321, "rows": 5555, "with_rows": 3056, "frozen": false, "rows_from_fmp": 0, "changed": 13271, "written": 13271, "refused": null}}}
- `04:15:01`    12-03 03:40 [actions-index] {"version": "1.0.0", "dry_run": false, "listed": 13271, "seconds": 20.9, "sets": {"dividends": {"months_read": 296, "rows": 341722, "with_rows": 7519, "frozen": false, "rows_from_fmp": 0, "changed": 312, "written": 312, "refused": null}, "splits": {"months_read": 321, "rows": 5558, "with_rows": 3056, "frozen": false, "rows_from_fmp": 0, "changed": 3, "written": 3, "refused": null}}}
- `04:15:01` ✅ an own run at 03:40 UTC on each day due (1 due, missing [])
- `04:15:01` ✅ once a day and no more: {'2026-12-03': 1}
- `04:15:01` ✅ an own run fits the function (600 s, 2,048 MB): longest 21.1 s, most memory 932 MB
- `04:15:01` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `04:15:01` manifest: version 1.0.0, generated 2026-12-03T03:40:03+00:00, listed 13271, 20.9 s
- `04:15:01`    dividends: {"months": 296, "months_read": 296, "bank_last_written": "2026-12-03T01:08+00:00", "rows_from_the_bank": 341722, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 7519, "rows": 341722, "changed": 312, "written": 312, "rows_kept": 341722}
- `04:15:01`    splits: {"months": 321, "months_read": 321, "bank_last_written": "2026-12-02T22:48+00:00", "rows_from_the_bank": 5558, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 3056, "rows": 5558, "changed": 3, "written": 3, "rows_kept": 5558}
- `04:15:01` ✅ neither set was refused; 13271 listings
- `04:15:01` ✅ the manifest is of the last day (2026-12-03T03:40:03+00:00)
- `04:15:01` ✅ an own run writes only what changed: dividends 312, splits 3 documents
- `04:15:01` the Polygon bank is fed (last written 2026-12-03T01:08+00:00); rows added from FMP: dividends 0, splits 0
## 4. the stand-in reading the shelf from inside, Massive beside it, and a stranger

- `04:15:02` ✅ dividends: the stand-in gives 95 rows from the shelf, Massive now 95; rows apart 0 (one declared since the run is expected); {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `04:15:03` ✅ splits: the stand-in gives 4 rows from the shelf, Massive now 4; rows apart 0 (one declared since the run is expected); {'source': 'shelf splits', 'as_of': '2026-12-02', 'built_from': ["polygon-bank splits (Massive's own rows, months since 1993-06)"]}
- `04:15:03` ✅ a stranger asking the bucket for massive-standin/dividends/KO.json.gz is refused (HTTP 403)
- `04:15:03` ✅ a stranger asking the bucket for massive-standin/_index/actions-manifest.json is refused (HTTP 403)
- `04:15:03` ✅ a stranger asking the bucket for exchange-bars/BTCUSD.json.gz is refused (HTTP 403)
- `04:15:03` ✅ clean

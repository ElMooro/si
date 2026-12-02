# 7158 - the dividends and splits index running by itself, 2026-12-02T14:27+00:00 (read-only)

**Status:** success  
**Duration:** 6.8s  
**Finished:** 2026-12-02T14:27:33+00:00  

## Log
## 1. the code and the schedule

- `14:27:27` ✅ the function holds the repo's 2 modules, byte for byte (2048 MB, 600 s, state Active)
- `14:27:28` ✅ the schedule: ENABLED, cron(40 3 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `14:27:30` runs in all: 1 (the first light by hand + 0 of its own): [('12-02 14:02', 146.0, 1381)]
- `14:27:30`    12-02 14:02 [actions-index] {"version": "1.0.0", "dry_run": false, "listed": 13271, "seconds": 145.8, "sets": {"dividends": {"months_read": 296, "rows": 341497, "with_rows": 7518, "frozen": false, "rows_from_fmp": 0, "changed": 13271, "written": 13271, "refused": null}, "splits": {"months_read": 321, "rows": 5555, "with_rows": 3056, "frozen": false, "rows_from_fmp": 0, "changed": 13271, "written": 13271, "refused": null}}}
- `14:27:30` no own run is due yet: the first is 2026-12-03 03:40 UTC
- `14:27:30` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `14:27:30` manifest: version 1.0.0, generated 2026-12-02T13:59:36+00:00, listed 13271, 145.8 s
- `14:27:30`    dividends: {"months": 296, "months_read": 296, "bank_last_written": "2026-12-01T23:17+00:00", "rows_from_the_bank": 341497, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 7518, "rows": 341497, "changed": 13271, "written": 13271, "rows_kept": 341497}
- `14:27:30`    splits: {"months": 321, "months_read": 321, "bank_last_written": "2026-12-01T22:09+00:00", "rows_from_the_bank": 5555, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 3056, "rows": 5555, "changed": 13271, "written": 13271, "rows_kept": 5555}
- `14:27:30` ✅ neither set was refused; 13271 listings
- `14:27:30` the Polygon bank is fed (last written 2026-12-01T23:17+00:00); rows added from FMP: dividends 0, splits 0
## 4. the stand-in reading the shelf from inside, Massive beside it, and a stranger

- `14:27:31` ✅ dividends: the stand-in gives 95 rows from the shelf, Massive now 95; rows apart 0 (one declared since the run is expected); {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `14:27:32` ✅ splits: the stand-in gives 4 rows from the shelf, Massive now 4; rows apart 0 (one declared since the run is expected); {'source': 'shelf splits', 'as_of': '2026-12-02', 'built_from': ["polygon-bank splits (Massive's own rows, months since 1993-06)"]}
- `14:27:32` ✅ a stranger asking the bucket for massive-standin/dividends/KO.json.gz is refused (HTTP 403)
- `14:27:33` ✅ a stranger asking the bucket for massive-standin/_index/actions-manifest.json is refused (HTTP 403)
- `14:27:33` ✅ a stranger asking the bucket for exchange-bars/BTCUSD.json.gz is refused (HTTP 403)
- `14:27:33` ✅ clean

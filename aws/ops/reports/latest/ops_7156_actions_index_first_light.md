# 7156 - a listed ticker's dividends and splits for the stand-in: first light, 2026-12-02T13:59+00:00

**Status:** failure  
**Duration:** 170.9s  
**Finished:** 2026-12-02T14:02:22+00:00  

## Error

```
SystemExit: 1
```

## Data

| dividend_rows | failed_checks | listed | ran | seconds | split_rows |
|---|---|---|---|---|---|
| 341497 | 2 | 13271 | 2026-12-02T13:59:35+00:00 | 145.8 | 5555 |

## Log
## The function, its code, its schedule

- `13:59:32` justhodl-actions-index: python3.12, 1536 MB, 600 s, state Active, last update Successful, code changed 2026-12-02T13:57:30
- `13:59:32` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'ai_build.py']
- `13:59:33` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `13:59:33` ✅ the function and justhodl-actions-index-daily cron(40 3 * * ? *) (UTC, target justhodl-actions-index) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `13:59:35` ✅ manifest uploaded: 1062 entries + justhodl-actions-index-daily cron(40 3 * * ? *); backup backups/schedule-manifest/20261202T135934Z/ in the private bucket
## First light: one run

- `13:59:35` ONE run started by hand at 13:59:35 UTC (HTTP 202)
- `14:02:06` data/warm/massive-standin/_index/actions-manifest.json was written 14:02:03 UTC, 147 s after the start
## What it wrote

- `14:02:14` {"schema": "actions-index-manifest.v1", "engine": "justhodl-actions-index", "version": "1.0.0", "generated_at": "2026-12-02T13:59:36+00:00", "reads": "data/warm/polygon-bank/dividends|splits/<month>, data/warm/fmp/dividends-calendar|splits-calendar/<month> once the bank is frozen", "listed": 13271, "seconds": 145.8}
- `14:02:14`   dividends: {"months": 296, "months_read": 296, "bank_last_written": "2026-12-01T23:17+00:00", "rows_from_the_bank": 341497, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 7518, "rows": 341497, "changed": 13271, "written": 13271, "rows_kept": 341497}
- `14:02:14`   splits: {"months": 321, "months_read": 321, "bank_last_written": "2026-12-01T22:09+00:00", "rows_from_the_bank": 5555, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 3056, "rows": 5555, "changed": 13271, "written": 13271, "rows_kept": 5555}
- `14:02:14` ✅ the run kept both sets for 13271 listings
- `14:02:14` ✅ a document for every listing: 13271 of dividends (7518 with rows, 341497 rows), 13271 of splits (3056 with rows, 5555 rows)
- `14:02:14` ✅ Massive feeds the bank (last written 2026-12-01T23:17+00:00): every row is Massive's own
- `14:02:14` ✅ the state holds a fingerprint a document (13271 and 13271)
- `14:02:14` ✅ dividends/KO.json.gz: 95 rows, newest 2026-12-01; ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]
- `14:02:14` ✅ dividends/NFLX.json.gz: 0 rows, newest None; ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]
- `14:02:15` ✅ splits/AAPL.json.gz: 4 rows, newest 2020-08-31; ["polygon-bank splits (Massive's own rows, months since 1993-06)"]
- `14:02:15` ✅ dividends/BRK.B.json.gz: 0 rows, newest None; ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]
- `14:02:16` ✅ corporate-actions asking for a ticker's dividends: the stand-in gives 92 rows from the shelf, Massive now 92, the same rows: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `14:02:17` ✅ corporate-actions asking for its splits: the stand-in gives 2 rows from the shelf, Massive now 2, the same rows: True; {'source': 'shelf splits', 'as_of': '2026-12-02', 'built_from': ["polygon-bank splits (Massive's own rows, months since 1993-06)"]}
- `14:02:18` ✅ asset-compass asking for a year of dividends: the stand-in gives 4 rows from the shelf, Massive now 4, the same rows: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `14:02:19` ✅ gap-metrics asking for MUB's: the stand-in gives 13 rows from the shelf, Massive now 13, the same rows: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `14:02:20` ✅ a company that pays nothing: the stand-in gives 0 rows from the shelf, Massive now 0, the same rows: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `14:02:20` ✗ a stranger asking the bucket for dividends/KO.json.gz is answered HTTP 200 (refused)
- `14:02:20` ✗ a stranger asking the bucket for _index/actions-state.json.gz is answered HTTP 200 (refused)
- `14:02:21` ✅ a stranger asking the bucket for _index/actions-manifest.json is answered HTTP 200 (the manifest holds counts and dates only)
## The run's own account

- `14:02:22` ✅ no error, timeout or memory failure in its log: []

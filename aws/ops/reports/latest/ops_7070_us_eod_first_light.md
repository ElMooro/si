# 7070 - the US end-of-day stand-in: first light, 2026-11-30T01:20+00:00

**Status:** success  
**Duration:** 132.1s  
**Finished:** 2026-11-30T01:22:55+00:00  

## Data

| failed_checks | newest | ran | sessions | stands_in_for |
|---|---|---|---|---|
| 0 | 2026-11-27 | 2026-11-30T01:20:44+00:00 | 2 | 0 |

## Log
## 1. The function, its code, its schedule

- `01:20:43` justhodl-us-eod: python3.12, 1024 MB, 300 s, state Active, last update Successful, code changed 2026-11-30T01:19:35
- `01:20:43` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'ue_build.py']
- `01:20:44` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `01:20:44` ✅ the function and justhodl-us-eod-daily cron(44 2 * * ? *) (UTC, target justhodl-us-eod) match config.json; once a day, no self-retry
## 2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `01:20:44` ✅ manifest uploaded: 1050 entries + justhodl-us-eod-daily cron(44 2 * * ? *); backup backups/schedule-manifest/20261130T012044Z/ in the private bucket
## 3. First light: one run

- `01:20:44` ONE run started by hand at 01:20:44 UTC (HTTP 202)
- `01:22:55` the manifest was written 01:22:54 UTC, 129 s after the start
## 4. What it wrote

- `01:22:55` the manifest: version 1.0.0, generated 2026-11-30T01:20:45+00:00, newest session 2026-11-27, stands in for [], no session {'2026-11-26': "FMP's file holds 1 US rows of this date: not a session (a holiday)"}, universe {'names': 13271, 'source': 'Nasdaq Trader symbol directory, read this run'}, last run {'fmp': {'whole_market_files_asked': 3, 'mb_on_the_wire': 10.52}, 'seconds': 128.1}
- `01:22:55` ✅ 2 sessions built from FMP's whole-market file for 13271 US-listed tickers (Nasdaq Trader symbol directory, read this run); it stands in for none: Massive's files are all there
- `01:22:55` ✅ 2026-11-27: 12556 names; 12238 of Massive's 12450 tickers (98.30% of names, 99.874% of dollars); close within 0.1% on 98.95%, all four prices within 0.2% on 97.89%; volume ratio 1.0; asked by name 43, answered 0
- `01:22:55` ✅ 2026-11-27: its own document (0.24 MB) and FMP's file as it came (1.15 MB) are kept; Massive's file of that day is as it was (written 11-28 02:29)
- `01:22:55` ✅ 2026-11-25: 12729 names; 12401 of Massive's 12616 tickers (98.30% of names, 99.923% of dollars); close within 0.1% on 98.73%, all four prices within 0.2% on 97.51%; volume ratio 1.0; asked by name 45, answered 0
- `01:22:55` ✅ 2026-11-25: its own document (0.25 MB) and FMP's file as it came (1.27 MB) are kept; Massive's file of that day is as it was (written 11-26 02:29)
- `01:22:55` 2026-11-27 in its own document: [{'T': 'SPY', 'v': 40442229.0, 'o': 725.86, 'c': 728.32, 'h': 729.15, 'l': 719.61, 't': 1795813200000}, {'T': 'AAPL', 'v': 22683910.0, 'o': 358.21, 'c': 358.54, 'h': 359.5, 'l': 355.64, 't': 1795813200000}, {'T': 'BRK.B', 'v': 2484408.0, 'o': 580.48, 'c': 580.79, 'h': 583.73, 'l': 579.5, 't': 1795813200000}]
- `01:22:55` ✅ the document says what it is and what it does not carry: {'session': '2026-11-27', 'source': 'FMP /stable/eod-bulk, the whole-market end-of-day file', 'universe_names': 13271, 'names': 12556, 'asked_by_name': 0, 'not_carried': ['vw', 'n']}
- `01:22:55` ✅ the stand-in is lit: 2 sessions kept beside Massive's, none replaced

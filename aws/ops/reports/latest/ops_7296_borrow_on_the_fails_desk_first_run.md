# ops 7296 - the two banks in five engines: deployed; the Fails to deliver desk once (apply once)

**Status:** success  
**Duration:** 26.1s  
**Finished:** 2026-12-07T07:44:56+00:00  

## Data

| bytes | dear | failures | shown |
|---|---|---|---|
| 312212 | 406 | 0 | 659 |

## Log
## A. what is deployed

- `07:44:30` justhodl-fails-to-deliver: code of 2026-12-07T07:43:04; state Active; 1536 MB, 300 s
- `07:44:30` ✅ justhodl-fails-to-deliver: the deployed code is the repository's, byte for byte (lambda_function.py, ftd_build.py, ftd_history.py, dealer_fails.py), and its zip holds the two readers
- `07:44:30` justhodl-short-book: code of 2026-12-07T07:43:30; state Active; 512 MB, 240 s
- `07:44:30` ✅ justhodl-short-book: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
- `07:44:30` justhodl-ai-infra-stack: code of 2026-12-07T07:41:40; state Active; 512 MB, 300 s
- `07:44:30` ✅ justhodl-ai-infra-stack: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
- `07:44:31` justhodl-apac-flows: code of 2026-12-07T07:42:09; state Active; 512 MB, 300 s
- `07:44:31` ✅ justhodl-apac-flows: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
- `07:44:31` justhodl-catalyst-calendar: code of 2026-12-07T07:42:34; state Active; 512 MB, 120 s
- `07:44:31` ✅ justhodl-catalyst-calendar: the deployed code is the repository's, byte for byte (lambda_function.py, catalyst_sources.py), and its zip holds the two readers
## B. the bucket's engine list

- `07:44:32` ✅ the bucket's engine list is the repository's: the same 953 engines, their source records refreshed (previous copy under s3://justhodl-ops-private-857687956942/backups/engine-manifest/20261207T074431Z/)
## C. the Fails to deliver desk, once

- `07:44:55` justhodl-fails-to-deliver ran 23 s; status 200; function error None
- `07:44:55` returned: {"ok": true, "version": "1.4.0", "dry_run": false, "as_of": "2026-11-13", "dates": 125, "files_read": 256, "records": 18542, "observations": 720793, "symbols": 18512, "rows": 14058, "read_s": 11.7, "securities": 7583, "usd": 7171339848.31, "desk_bytes": 312212, "table_bytes": 1965355, "history_files": 256, "history_bytes": 11593633, "dealers": {"ok": true, "reason": null, "bytes": 619582, "as_of": "2026-11-25", "weeks": 1900, "highest_level": "high"}, "borrow": {"ok": true, "why": null, "day": "2026-12-04", "with_a_reading": 1380, "dear": 406, "very_dear": 120, "tickers_shown": 659}, "market_history": {"ok": true, "reason": null, "bytes": 959160, "first": "2004-03-22", "last": "2026-11-13", "dates": 5659, "level": "normal"}, "history_written": 0, "seconds": 22.6}
- `07:44:55` ✅ the desk ran as 1.4.0 with the borrow reading: {"ok": true, "why": null, "day": "2026-12-04", "with_a_reading": 1380, "dear": 406, "very_dear": 120, "tickers_shown": 659}
- `07:44:55` ✅ data/fails-to-deliver.json: 312,212 bytes (was 197,274), borrow table of 2026-12-04, read 2026-12-06 23:28:13 New York
- `07:44:55` ✅ the fails figures are as they were: as of 2026-11-13, 7,583 securities, the same dollars on every date
- `07:44:55` ✅ the boards made of the SEC's figures list the same symbols in the same order; one board is new: dear_to_borrow (400 rows of 406)
- `07:44:55` boards that also read the warehouse (share counts, classes, volume) and differ from the last run's: none
- `07:44:55` ✅ a reading beside 659 symbols of the 19,212 in the bank: an excerpt
- `07:44:55` ✅ the new board: balances of 10,000 shares or more costing 10% a year or more, dearest first; first [['CHSN', 4438.4777, 1000, 10714.8], ['GDHG', 2244.2478, 91, 9300.0], ['CLRO', 998.5543, 35000, 140870.4], ['RZAI', 952.3426, 40000, 80305.19], ['MEDS', 942.6967, 250000, 17968.11]]
- `07:44:55` ✅ the table of every symbol has the same 21 columns and 14,058 rows: no borrow column
- `07:44:55` ✅ no identifier of a security and no address in the desk document
- `07:44:56` ✅ a visitor can read the desk's document
- `07:44:56` ✅ a stranger is still refused the bank itself: [403]
- `07:44:56` borrow block: {"reader": "borrow_read 1.0.0", "bank": "justhodl-borrow-bank", "ok": true, "why": null, "day": "2026-12-04", "file_time_new_york": "2026-12-06 23:28:13", "tickers_in_the_bank": 19212, "sessions_held": 1, "market_fee_median": 1.22, "dear_from_pct": 10.0, "very_dear_from_pct": 50.0, "scarce_under_shares": 10000, "tickers_shown": 659, "failing_threshold_shares": 1491, "with_a_reading": 1380, "fee_median": 3.595, "dear": 406, "very_dear": 120, "over_100": 73, "dear_usd": 998971868.17, "dear_listed": 400, "board_rows": 400}
- `07:44:56`    largest_usd          first rows (symbol, fee %, shares on offer, dollars): [['SOXL', 1.4586, 5600000, 537807462.26], ['IDEQ', 6.7312, 300000, 281618253.5], ['FELC', 4.068, 200000, 238762725.75], ['CRWV', 0.3795, 3100000, 181536576.0], ['EMB', 1.5518, 1800000, 160380161.06], ['HYG', 0.3865, 8900000, 149277075.66]]
- `07:44:56`    largest_stocks_usd   first rows (symbol, fee %, shares on offer, dollars): [['CRWV', 0.3795, 3100000, 181536576.0], ['IREN', 0.4401, 8900000, 80485847.16], ['MU', 0.25, 'over 10m', 70989300.4], ['CBRS', 0.2985, 4400000, 59850174.5], ['NVDA', 0.25, 'over 10m', 50786500.67], ['AAPL', 0.25, 'over 10m', 47680612.16]]
- `07:44:56`    threshold_like       first rows (symbol, fee %, shares on offer, dollars): [['WORX', 104.3335, 200000, 31750.0], ['YMT', 451.3155, 10000, 450011.52], ['OPTT', 39.5269, 600000, 246332.04], ['UVIX', 73.2109, 5000, 13086128.16], ['NVD', 15.2979, 1400000, 7473996.8], ['CHSN', 4438.4777, 1000, 10714.8]]

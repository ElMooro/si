# 7162 - the list of listings and every ticker's details for the stand-in: first light, 2026-12-02T15:35+00:00

**Status:** success  
**Duration:** 198.9s  
**Finished:** 2026-12-02T15:38:47+00:00  

## Data

| counts | documents | failed_checks | listed | ran | seconds |
|---|---|---|---|---|---|
| {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2} | 13271 | 0 | 13271 | 2026-12-02T15:35:31+00:00 | 135.0 |

## Log
## The function, its code, its schedule

- `15:35:28` justhodl-reference-shelf: python3.12, 2048 MB, 900 s, state Active, last update Successful, code changed 2026-12-02T15:33:02
- `15:35:29` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'rs_build.py']
- `15:35:29` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `15:35:29` ✅ the function and justhodl-reference-shelf-daily cron(20 4 * * ? *) (UTC, target justhodl-reference-shelf) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `15:35:31` ✅ manifest uploaded: 1063 entries + justhodl-reference-shelf-daily cron(20 4 * * ? *); backup backups/schedule-manifest/20261202T153530Z/ in the private bucket
## First light: one run

- `15:35:31` ONE run started by hand at 15:35:31 UTC (HTTP 202)
- `15:37:48` data/warm/massive-standin/_index/reference-manifest.json was written 15:37:48 UTC, 136 s after the start
## What it wrote

- `15:37:57` the list: {"massive_list": 13271, "directory": 13266, "beside_the_directory": {"on_both": 13266, "only_massive": 5, "only_directory": 0, "type_rule_agrees": 12634, "exchange_agrees": 13266}, "from": "massive", "rows": 13271, "gone": 0, "massive_list_written": "2026-12-01T19:52+00:00", "directory_written": "2026-12-01T02:44+00:00", "frozen": false, "written": true}
- `15:37:57` details: {"tickers": 13271, "massive_documents_read": 13269, "changed": 13271, "written": 13271, "filings": {"files_changed_since_last_looked": 5749, "read": 5749, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3501}, "split_months_read": ["2026-10", "2026-11", "2026-12"], "tickers_with_a_split_in_them": 772, "funds_in_the_ledger": 6357, "counts": {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2}, "beside_massive_when_it_next_read_the_ticker": {}}
- `15:37:57` ✅ the run kept the list: 13271 rows, Massive's own (the bank's list was written 2026-12-01T19:52+00:00)
- `15:37:57` ✅ a details document for every listing: 13271 written; Massive's own document read for 13269
- `15:37:57` ✅ the state: brought through 2026-12-02, a fingerprint a document (13271), share counts of 9369 tickers, 3501 filed counts
- `15:37:57` ✅ the list on the shelf is Massive's 13271 rows without the identifiers; a row's fields: ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']
- `15:38:35` ✅ 13271 details documents on the shelf, each its own ticker's (13271); identifier fields in them: none
- `15:38:35`    every field name in them: ['active', 'address', 'address1', 'address2', 'as_of', 'base', 'branding', 'city', 'currency_name', 'description', 'homepage_url', 'icon_url', 'kept', 'list_date', 'locale', 'logo_url', 'market', 'market_cap', 'name', 'phone_number', 'postal_code', 'primary_exchange', 'request_id', 'results', 'round_lot', 'share_class_shares_outstanding', 'shares', 'sic_code', 'sic_description', 'source', 'state', 'status', 'ticker', 'ticker_root', 'ticker_suffix', 'total_employees', 'type', 'weighted_shares_outstanding']
- `15:38:35`    where a document's share counts are from: {'massive': 6807, None: 3902, 'ledger': 2562}
- `15:38:37` ✅ AAPL from the shelf: six plain fields equal Massive's live answer on 6; weighted shares 0.00% apart, one class 0.00% apart, market cap 0.05% apart
- `15:38:38` ✅ MSFT from the shelf: six plain fields equal Massive's live answer on 6; weighted shares 0.00% apart, one class 0.00% apart, market cap 0.47% apart
- `15:38:38` ✅ BRK.B from the shelf: six plain fields equal Massive's live answer on 6; weighted shares 0.00% apart, one class 0.00% apart, market cap 0.24% apart
- `15:38:39` ✅ GOOGL from the shelf: six plain fields equal Massive's live answer on 6; weighted shares 0.00% apart, one class 0.00% apart, market cap 2.65% apart
- `15:38:40` ✅ JPM from the shelf: six plain fields equal Massive's live answer on 6; weighted shares 0.00% apart, one class 0.00% apart, market cap 1.22% apart
- `15:38:41` ✅ SPY from the shelf: six plain fields equal Massive's live answer on 6; weighted shares neither has one, one class 0.44% apart, market cap neither has one
- `15:38:42` ✅ QQQ from the shelf: six plain fields equal Massive's live answer on 6; weighted shares neither has one, one class 0.17% apart, market cap neither has one
- `15:38:43` ✅ TLT from the shelf: six plain fields equal Massive's live answer on 6; weighted shares neither has one, one class 0.32% apart, market cap neither has one
- `15:38:44` ✅ the list of depositary receipts from the shelf: 379 tickers; Massive live 379; the same in the same order: True
- `15:38:44` ✅ a stranger asking the bucket for tickers-stocks-active/latest.json.gz is refused (HTTP 403)
- `15:38:44` ✅ a stranger asking the bucket for ticker-details/AAPL.json.gz is refused (HTTP 403)
- `15:38:45` ✅ a stranger asking the bucket for _index/reference-state.json.gz is refused (HTTP 403)
- `15:38:45` ✅ a stranger asking the bucket for _index/reference-manifest.json is refused (HTTP 403)
## The run's own account

- `15:38:47` ✅ no error, timeout or memory failure in its log: []
- `15:38:47` ✅ justhodl-reference-shelf is lit

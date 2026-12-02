# 7163 - the list and details shelf running by itself, 2026-12-02T15:40+00:00 (read-only)

**Status:** success  
**Duration:** 7.7s  
**Finished:** 2026-12-02T15:40:43+00:00  

## Log
## 1. the code and the schedule

- `15:40:36` ✅ the function holds the repo's 2 modules, byte for byte (2048 MB, 900 s, state Active)
- `15:40:36` ✅ the schedule: ENABLED, cron(20 4 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `15:40:39` runs in all: 1 (the first light by hand + 0 of its own): [('12-02 15:37', 135.2, 275)]
- `15:40:39`    12-02 15:37 [reference-shelf] {"version": "1.0.0", "dry_run": false, "seconds": 135.0, "not_written": [], "list": {"from": "massive", "rows": 13271, "frozen": false, "new_from_the_directory": null, "gone": 0, "written": true, "refused": null}, "details": {"tickers": 13271, "massive_documents_read": 13269, "changed": 13271, "written": 13271, "counts": {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2}, "filings": {"files_changed_since_last_looked": 5749, "read": 5749, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3501}, "refused": null}}
- `15:40:39` no own run is due yet: the first is 2026-12-03 04:20 UTC
- `15:40:39` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `15:40:39` manifest: version 1.0.0, generated 2026-12-02T15:35:32+00:00, 135.0 s, not written []
- `15:40:39`    the list: {"massive_list": 13271, "directory": 13266, "beside_the_directory": {"on_both": 13266, "only_massive": 5, "only_directory": 0, "type_rule_agrees": 12634, "exchange_agrees": 13266}, "from": "massive", "rows": 13271, "gone": 0, "massive_list_written": "2026-12-01T19:52+00:00", "directory_written": "2026-12-01T02:44+00:00", "frozen": false, "written": true}
- `15:40:39`    details: {"tickers": 13271, "massive_documents_read": 13269, "changed": 13271, "written": 13271, "filings": {"files_changed_since_last_looked": 5749, "read": 5749, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3501}, "split_months_read": ["2026-10", "2026-11", "2026-12"], "tickers_with_a_split_in_them": 772, "funds_in_the_ledger": 6357, "counts": {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2}, "beside_massive_when_it_next_read_the_ticker": {}}
- `15:40:39` ✅ nothing was refused; the list holds 13271 tickers, from massive
- `15:40:39`    the directory beside Massive's list: on both 13266, only Massive 5, only the directory 0; the name rule gives Massive's type on 12634; the exchange on 13266
- `15:40:39`    counts carried from a filing or the ledger, beside Massive's own when it next read the ticker: {}
- `15:40:39` ✅ the list on the shelf was written 2026-12-02T15:37+00:00 (the stand-in refuses one older than 45 days)
- `15:40:39` ✅ every details document was written within 0 days (the oldest; the stand-in refuses one older than 45): median 0
- `15:40:39`    share counts kept for 9369 tickers, by source {'massive': 6807, 'ledger': 2562}; held now 251
## 4. the stand-in reading the shelf from inside, Massive beside it, and a stranger

- `15:40:41` ✅ AAPL: the stand-in answers from the shelf (written 2026-12-02); apart from Massive's live answer: {'weighted_shares_outstanding': '0.00%', 'share_class_shares_outstanding': '0.00%', 'market_cap': '0.05%'}
- `15:40:41` ✅ SPY: the stand-in answers from the shelf (written 2026-12-02); apart from Massive's live answer: {'share_class_shares_outstanding': '0.44%'}
- `15:40:42` ✅ the list of depositary receipts: 379 from the shelf, Massive now 379; tickers apart 0 (a listing or delisting since the run is expected)
- `15:40:42` ✅ a stranger asking the bucket for tickers-stocks-active/latest.json.gz is refused (HTTP 403)
- `15:40:43` ✅ a stranger asking the bucket for ticker-details/AAPL.json.gz is refused (HTTP 403)
- `15:40:43` ✅ a stranger asking the bucket for _index/reference-state.json.gz is refused (HTTP 403)
- `15:40:43` ✅ clean

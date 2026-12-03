# 7163 - the list and details shelf running by itself, 2026-12-03T04:53+00:00 (read-only)

**Status:** success  
**Duration:** 7.8s  
**Finished:** 2026-12-03T04:53:09+00:00  

## Log
## 1. the code and the schedule

- `04:53:01` ✅ the function holds the repo's 2 modules, byte for byte (2048 MB, 900 s, state Active)
- `04:53:01` ✅ the schedule: ENABLED, cron(20 4 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `04:53:06` runs in all: 2 (the first light by hand + 1 of its own): [('12-02 15:37', 135.2, 275), ('12-03 04:21', 46.9, 239)]
- `04:53:06`    12-02 15:37 [reference-shelf] {"version": "1.0.0", "dry_run": false, "seconds": 135.0, "not_written": [], "list": {"from": "massive", "rows": 13271, "frozen": false, "new_from_the_directory": null, "gone": 0, "written": true, "refused": null}, "details": {"tickers": 13271, "massive_documents_read": 13269, "changed": 13271, "written": 13271, "counts": {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2}, "filings": {"files_changed_since_last_looked": 5749, "read": 5749, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3501}, "refused": null}}
- `04:53:06`    12-03 04:21 [reference-shelf] {"version": "1.0.0", "dry_run": false, "seconds": 46.8, "not_written": [], "list": {"from": "massive", "rows": 13276, "frozen": false, "new_from_the_directory": null, "gone": 0, "written": true, "refused": null}, "details": {"tickers": 13276, "massive_documents_read": 13266, "changed": 833, "written": 833, "counts": {"count_from_ledger": 2562, "count_from_massive": 6805, "held": 251, "held_now": 251, "split": 14, "tickers_massive_never_described": 10}, "filings": {"files_changed_since_last_looked": 0, "read": 0, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3499}, "refused": null}}
- `04:53:06` ✅ an own run at 04:20 UTC on each day due (1 due, missing [])
- `04:53:06` ✅ once a day and no more: {'2026-12-03': 1}
- `04:53:06` ✅ an own run fits the function (900 s, 2,048 MB): longest 46.9 s, most memory 239 MB
- `04:53:06` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `04:53:06` manifest: version 1.0.0, generated 2026-12-03T04:20:13+00:00, 46.8 s, not written []
- `04:53:06`    the list: {"massive_list": 13276, "directory": 13266, "beside_the_directory": {"on_both": 13265, "only_massive": 11, "only_directory": 1, "type_rule_agrees": 12633, "exchange_agrees": 13265}, "from": "massive", "rows": 13276, "gone": 0, "massive_list_written": "2026-12-02T22:41+00:00", "directory_written": "2026-12-01T02:44+00:00", "frozen": false, "written": true}
- `04:53:06`    details: {"tickers": 13276, "massive_documents_read": 13266, "changed": 833, "written": 833, "filings": {"files_changed_since_last_looked": 0, "read": 0, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3499}, "split_months_read": ["2026-10", "2026-11", "2026-12"], "tickers_with_a_split_in_them": 780, "funds_in_the_ledger": 6357, "counts": {"count_from_ledger": 2562, "count_from_massive": 6805, "held": 251, "held_now": 251, "split": 14, "tickers_massive_never_described": 10}, "beside_massive_when_it_next_read_the_ticker": {}}
- `04:53:06` ✅ nothing was refused; the list holds 13276 tickers, from massive
- `04:53:06`    the directory beside Massive's list: on both 13265, only Massive 11, only the directory 1; the name rule gives Massive's type on 12633; the exchange on 13265
- `04:53:06`    counts carried from a filing or the ledger, beside Massive's own when it next read the ticker: {}
- `04:53:06` ✅ the manifest is of the last day (2026-12-03T04:20:13+00:00)
- `04:53:06` ✅ an own run writes only a document that changed or is getting old: 833 of 13276
- `04:53:06` ✅ the list on the shelf was written 2026-12-03T04:21+00:00 (the stand-in refuses one older than 45 days)
- `04:53:06` ✅ every details document was written within 1 days (the oldest; the stand-in refuses one older than 45): median 1
- `04:53:06`    share counts kept for 9367 tickers, by source {'massive': 6805, 'ledger': 2562}; held now 251
## 4. the stand-in reading the shelf from inside, Massive beside it, and a stranger

- `04:53:07` ✅ AAPL: the stand-in answers from the shelf (written 2026-12-02); apart from Massive's live answer: {'weighted_shares_outstanding': '0.00%', 'share_class_shares_outstanding': '0.00%', 'market_cap': '0.07%'}
- `04:53:08` ✅ SPY: the stand-in answers from the shelf (written 2026-12-02); apart from Massive's live answer: {'share_class_shares_outstanding': '0.44%'}
- `04:53:08` ✅ the list of depositary receipts: 379 from the shelf, Massive now 379; tickers apart 0 (a listing or delisting since the run is expected)
- `04:53:08` ✅ a stranger asking the bucket for tickers-stocks-active/latest.json.gz is refused (HTTP 403)
- `04:53:09` ✅ a stranger asking the bucket for ticker-details/AAPL.json.gz is refused (HTTP 403)
- `04:53:09` ✅ a stranger asking the bucket for _index/reference-state.json.gz is refused (HTTP 403)
- `04:53:09` ✅ clean

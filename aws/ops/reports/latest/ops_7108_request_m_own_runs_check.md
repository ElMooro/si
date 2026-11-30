# 7108 - the second build's engines' own runs, 2026-11-30T18:42+00:00 (read-only)

**Status:** success  
**Duration:** 22.2s  
**Finished:** 2026-11-30T18:43:15+00:00  

## Data

| engines | failed_checks | own_runs |
|---|---|---|
| 5 | 0 | {"justhodl-dark-pool-weekly": 0, "justhodl-stakes-harvest": 0, "justhodl-ownership-feed": 0, "justhodl-etf-issuers": 0, "justhodl-fund-owners": 0} |

## Log
## justhodl-dark-pool-weekly

- `18:42:54` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:58:27, 3008 MB, 900 s)
- `18:42:54` ✅ justhodl-dark-pool-weekly-daily: cron(17 3 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `18:42:57` every run since first light (ended, seconds, memory): [('11-30 17:27:13', 88.3, '961 of 3008 MB')]
- `18:42:57` ✅ ONE run by hand at first light, disclosed: [('11-30 17:27:13', 88.3)]
- `18:42:57` its first own run is due 2026-12-01 03:17 UTC: nothing of its own to judge yet (the run by hand ended 17:27:15 UTC)
- `18:42:57` ✅ no error, timeout or memory failure in its log: []
- `18:42:57` all its runs so far: 259 GB-seconds, about $0.0043 of Lambda time; a run a day at the last run's size is about $0.13 a month
## justhodl-stakes-harvest

- `18:42:58` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:50:56, 1024 MB, 900 s)
- `18:42:59` ✅ justhodl-stakes-harvest-daily: cron(41 10 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `18:43:01` every run since first light (ended, seconds, memory): [('11-30 17:28:18', 1.2, '169 of 1024 MB')]
- `18:43:01` ✅ ONE run by hand at first light, disclosed: [('11-30 17:28:18', 1.2)]
- `18:43:01` its first own run is due 2026-12-01 10:41 UTC: nothing of its own to judge yet (the run by hand ended 17:28:20 UTC)
- `18:43:01` ✅ no error, timeout or memory failure in its log: []
- `18:43:01` all its runs so far: 1 GB-seconds, about $0.0000 of Lambda time; a run a day at the last run's size is about $0.00 a month
## justhodl-ownership-feed

- `18:43:02` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T17:49:33, 1536 MB, 300 s)
- `18:43:02` ✅ justhodl-ownership-feed-daily: cron(37 21 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `18:43:05` every run since first light (ended, seconds, memory): [('11-30 17:54:21', 41.9, '799 of 1536 MB')]
- `18:43:05` ✅ ONE run by hand at first light, disclosed: [('11-30 17:54:21', 41.9)]
- `18:43:05` its first own run is due 2026-11-30 21:37 UTC: nothing of its own to judge yet (the run by hand ended 17:54:25 UTC)
- `18:43:05` ✅ no error, timeout or memory failure in its log: []
- `18:43:05` all its runs so far: 63 GB-seconds, about $0.0010 of Lambda time; a run a day at the last run's size is about $0.03 a month
## justhodl-etf-issuers

- `18:43:06` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T18:34:00, 1536 MB, 900 s)
- `18:43:06` ✅ justhodl-etf-issuers-daily: cron(26 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `18:43:09` every run since first light (ended, seconds, memory): [('11-30 18:22:26', 302.7, '758 of 1536 MB')]
- `18:43:09` ✅ ONE run by hand at first light, disclosed: [('11-30 18:22:26', 302.7)]
- `18:43:09` its first own run is due 2026-12-01 11:26 UTC: nothing of its own to judge yet (the run by hand ended 18:22:30 UTC)
- `18:43:09` ✅ no error, timeout or memory failure in its log: []
- `18:43:09` all its runs so far: 454 GB-seconds, about $0.0076 of Lambda time; a run a day at the last run's size is about $0.23 a month
## justhodl-fund-owners

- `18:43:10` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T18:08:30, 4096 MB, 900 s)
- `18:43:10` ✅ justhodl-fund-owners-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `18:43:13` every run since first light (ended, seconds, memory): [('11-30 18:13:47', 150.4, '2191 of 4096 MB')]
- `18:43:13` ✅ ONE run by hand at first light, disclosed: [('11-30 18:13:47', 150.4)]
- `18:43:13` its first own run is due 2026-11-30 23:52 UTC: nothing of its own to judge yet (the run by hand ended 18:13:50 UTC)
- `18:43:13` ✅ no error, timeout or memory failure in its log: []
- `18:43:13` all its runs so far: 602 GB-seconds, about $0.0100 of Lambda time; a run a day at the last run's size is about $0.30 a month
## Dark pools: FINRA's weekly file

- `18:43:13` generated 2026-11-30T17:26:21+00:00; as of {"T1": "2026-11-09", "T2": "2026-10-26", "OTCE": null}; stocks 14754; weekly files kept 432, asked in the last run 0, unanswered 0
- `18:43:13` ✅ the dark-pool document is fresh: 14754 stocks, 432 weekly files kept
- `18:43:14` ✅ NVDA's own page carries its weeks (53)
## Stakes: the Schedule 13D / 13G bank

- `18:43:14` generated 2026-11-30T17:28:18+00:00; through 2026-11-27; 14179 filings on file, 0 read in the last run, 0 left; errors {}
- `18:43:14` ✅ the stakes bank is whole: 14179 filings, 0 left to read
## Stakes and insiders: the feed

- `18:43:14` generated 2026-11-30T17:53:51+00:00; as of {"stakes": "2026-11-27", "insiders": "2026-11-27"}; window {"since": "2026-10-16", "days": 45, "stake_history_days": 200}; counts {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "on_funds": 428, "by_what_companies": {"raised": 456, "amended": 1042, "cut": 361, "new activist stake": 117, "new passive stake": 1449, "unchanged": 165, "below 5%": 1509}, "insider_buys": 707, "insider_sells": 2940, "insider_on_funds": 76, "insider_bought": 751327031, "insider_sold": 7199394730}
- `18:43:14` ✅ the feed is fresh: 5527 stake filings, 3647 insider trades in its window
- `18:43:14` the insider engine's own document was written 2026-11-29T21:10:22+00:00 (21.5 h ago): the feed is as fresh as it
## More issuers: their own holdings files

- `18:43:14` ark          {"status": "ok", "funds_listed": 8, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 7, "requests": 11, "bytes_read": 57746, "errors": {}, "not_read": [], "seconds": 0.4}
- `18:43:14` firsttrust   {"status": "ok", "funds_listed": 331, "asked_now": 331, "read_now": 331, "kept_now": 331, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 331, "requests": 331, "bytes_read": 112205129, "errors": {}, "not_read": [], "seconds": 36.2}
- `18:43:14` globalx      {"status": "ok", "funds_listed": 118, "asked_now": 118, "read_now": 116, "kept_now": 116, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 116, "requests": 118, "bytes_read": 857492, "errors": {"no header row with n, w": 2}, "not_read": ["BITS: no header row with n, w", "COMD: no header row with n, w"], "seconds": 4.5}
- `18:43:14` innovator    {"status": "ok", "funds_listed": 1, "asked_now": 1, "read_now": 179, "kept_now": 179, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 179, "requests": 1, "bytes_read": 1238859, "errors": {}, "not_read": [], "seconds": 7.3}
- `18:43:14` kraneshares  {"status": "ok", "funds_listed": 26, "asked_now": 26, "read_now": 26, "kept_now": 26, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 26, "requests": 26, "bytes_read": 125645, "errors": {}, "not_read": [], "seconds": 1.1}
- `18:43:14` proshares    {"status": "ok", "funds_listed": 160, "asked_now": 160, "read_now": 160, "kept_now": 160, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 160, "requests": 160, "bytes_read": 1984544, "errors": {}, "not_read": [], "seconds": 6.7}
- `18:43:14` ssga         {"status": "ok", "funds_listed": 188, "asked_now": 188, "read_now": 185, "kept_now": 185, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 185, "requests": 188, "bytes_read": 10553060, "errors": {"status 0": 2, "no dated holdings in the workbook": 1}, "not_read": ["GLD\u00ae: status 0", "GLDM\u00ae: status 0", "MMK: no dated holdings in the workbook"], "seconds": 23.1}
- `18:43:14` vaneck       {"status": "ok", "funds_listed": 93, "asked_now": 93, "read_now": 92, "kept_now": 92, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 92, "requests": 185, "bytes_read": 1296436, "errors": {"not a workbook": 1}, "not_read": ["OUNZ: not a workbook"], "seconds": 38.4}
- `18:43:14` vanguard     {"status": "ok", "funds_listed": 116, "asked_now": 116, "read_now": 114, "kept_now": 114, "unchanged": 0, "newest_day": "2026-10-31", "funds_on_newest_day": 77, "requests": 697, "bytes_read": 79015457, "errors": {"a part of the fund only": 2}, "not_read": ["VXUS: a part of the fund only", "BNDW: a part of the fund only"], "seconds": 170.2}
- `18:43:14` yieldmax     {"status": "ok", "funds_listed": 62, "asked_now": 62, "read_now": 62, "kept_now": 62, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 62, "requests": 62, "bytes_read": 232549, "errors": {}, "not_read": [], "seconds": 2.3}
- `18:43:14` on file: 1273 funds, {"First Trust": 331, "State Street": 185, "Innovator": 179, "ProShares": 160, "Global X": 116, "Vanguard": 114, "VanEck": 92, "YieldMax": 62, "KraneShares": 26, "ARK": 8}; worth $10248.8bn; by what a line is {"Equity": 8691.4, "Fixed Income / Other bonds": 663.9, "Fixed Income / Treasury": 625.7, "Fixed Income / Agency and mortgage": 91.1, "Funds": 77.3, "Cash": 54.8, "Other": 23.1, "Options": 19.3, "Futures": 2.2, "Swaps": -0.0}; newest day 2026-11-30
- `18:43:14` ✅ the issuers bank is fresh: 10 issuers read, 1273 funds on file
- `18:43:14` ✅ funds' holdings in the warehouse: 1273 objects for 1273 funds
- `18:43:15` the universe (version 1.1.0, generated 2026-11-30T18:35:57+00:00) reads them: every asset class [('US stocks', 10098.6), ('Foreign stocks', 2736.9), ('Treasuries', 933.6), ('Agency, mortgage and asset-backed', 265.9), ('Municipal bonds', 228.9), ('Corporate and other bonds', 1079.0), ('Cash', 211.9), ('Swaps, futures and options', 169.7), ('Other funds', 144.2), ('Not told', 670.0)]
- `18:43:15` ✅ the universe's look-through carries every asset class (10 classes)
## Registered funds: N-PORT

- `18:43:15` generated 2026-11-30T18:11:16+00:00; period {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}; totals {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 304432696151, "stocks": 8060, "stocks_value": 25219844377809, "bought": 1882178945416, "sold": 1784646047622}; the SEC bank's newest N-PORT archives ['2026q2_nport.zip', '2026q3_nport.zip']
- `18:43:15` its state: archives ['2026q3_nport.zip', '2026q2_nport.zip'], updated 2026-11-30T18:11:16+00:00, 8063 documents' marks
- `18:43:15` ✅ the fund document is built from the newest archive on file (2026q3_nport.zip; the bank's newest ['2026q3_nport.zip']): 13900 funds, 8060 stocks
- `18:43:15` ✅ Apple's own page: 2108 funds hold it

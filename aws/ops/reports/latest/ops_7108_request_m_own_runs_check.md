# 7108 - the second build's engines' own runs, 2026-12-01T16:06+00:00 (read-only)

**Status:** success  
**Duration:** 29.1s  
**Finished:** 2026-12-01T16:07:21+00:00  

## Data

| engines | failed_checks | own_runs |
|---|---|---|
| 5 | 0 | {"justhodl-dark-pool-weekly": 1, "justhodl-stakes-harvest": 1, "justhodl-ownership-feed": 1, "justhodl-etf-issuers": 1, "justhodl-fund-owners": 1} |

## Log
## justhodl-dark-pool-weekly

- `16:06:53` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:58:27, 3008 MB, 900 s)
- `16:06:54` ✅ justhodl-dark-pool-weekly-daily: cron(17 3 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:06:59` every run since first light (ended, seconds, memory): [('11-30 17:27:13', 88.3, '961 of 3008 MB'), ('12-01 03:17:34', 0.7, '99 of 3008 MB')]
- `16:06:59` ✅ ONE run by hand at first light, disclosed: [('11-30 17:27:13', 88.3)]
- `16:06:59` ✅ since first light: 1 runs of its own, all on its schedule at 03:17 UTC, one a day (1 were due): {'2026-12-01': 1}
- `16:06:59` ✅ its own runs fit: [(0.7, 99)]
- `16:06:59` ✅ no error, timeout or memory failure in its log: []
- `16:06:59` all its runs so far: 261 GB-seconds, about $0.0044 of Lambda time; a run a day at the last run's size is about $0.00 a month
## justhodl-stakes-harvest

- `16:06:59` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:50:56, 1024 MB, 900 s)
- `16:07:00` ✅ justhodl-stakes-harvest-daily: cron(41 10 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:07:04` every run since first light (ended, seconds, memory): [('11-30 17:28:18', 1.2, '169 of 1024 MB'), ('12-01 10:41:54', 7.2, '170 of 1024 MB')]
- `16:07:04` ✅ ONE run by hand at first light, disclosed: [('11-30 17:28:18', 1.2)]
- `16:07:04` ✅ since first light: 1 runs of its own, all on its schedule at 10:41 UTC, one a day (1 were due): {'2026-12-01': 1}
- `16:07:04` ✅ its own runs fit: [(7.2, 170)]
- `16:07:04` ✅ no error, timeout or memory failure in its log: []
- `16:07:04` all its runs so far: 8 GB-seconds, about $0.0001 of Lambda time; a run a day at the last run's size is about $0.00 a month
## justhodl-ownership-feed

- `16:07:05` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T17:49:33, 1536 MB, 300 s)
- `16:07:06` ✅ justhodl-ownership-feed-daily: cron(37 21 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:07:09` every run since first light (ended, seconds, memory): [('11-30 17:54:21', 41.9, '799 of 1536 MB'), ('11-30 21:37:14', 12.5, '800 of 1536 MB')]
- `16:07:09` ✅ ONE run by hand at first light, disclosed: [('11-30 17:54:21', 41.9)]
- `16:07:09` ✅ since first light: 1 runs of its own, all on its schedule at 21:37 UTC, one a day (1 were due): {'2026-11-30': 1}
- `16:07:09` ✅ its own runs fit: [(12.5, 800)]
- `16:07:09` ✅ no error, timeout or memory failure in its log: []
- `16:07:09` all its runs so far: 82 GB-seconds, about $0.0014 of Lambda time; a run a day at the last run's size is about $0.01 a month
## justhodl-etf-issuers

- `16:07:09` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T18:34:00, 1536 MB, 900 s)
- `16:07:10` ✅ justhodl-etf-issuers-daily: cron(26 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:07:15` every run since first light (ended, seconds, memory): [('11-30 18:22:26', 302.7, '758 of 1536 MB'), ('12-01 11:30:58', 251.1, '760 of 1536 MB')]
- `16:07:15` ✅ ONE run by hand at first light, disclosed: [('11-30 18:22:26', 302.7)]
- `16:07:15` ✅ since first light: 1 runs of its own, all on its schedule at 11:26 UTC, one a day (1 were due): {'2026-12-01': 1}
- `16:07:15` ✅ its own runs fit: [(251.1, 760)]
- `16:07:15` ✅ no error, timeout or memory failure in its log: []
- `16:07:15` all its runs so far: 831 GB-seconds, about $0.0138 of Lambda time; a run a day at the last run's size is about $0.19 a month
## justhodl-fund-owners

- `16:07:16` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T18:48:14, 4096 MB, 900 s)
- `16:07:16` ✅ justhodl-fund-owners-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:07:20` every run since first light (ended, seconds, memory): [('11-30 18:13:47', 150.4, '2191 of 4096 MB'), ('11-30 23:54:10', 126.5, '2192 of 4096 MB')]
- `16:07:20` ✅ ONE run by hand at first light, disclosed: [('11-30 18:13:47', 150.4)]
- `16:07:20` ✅ since first light: 1 runs of its own, all on its schedule at 23:52 UTC, one a day (1 were due): {'2026-11-30': 1}
- `16:07:20` ✅ its own runs fit: [(126.5, 2192)]
- `16:07:20` ✅ no error, timeout or memory failure in its log: []
- `16:07:20` all its runs so far: 1108 GB-seconds, about $0.0185 of Lambda time; a run a day at the last run's size is about $0.25 a month
## Dark pools: FINRA's weekly file

- `16:07:20` generated 2026-11-30T17:26:21+00:00; as of {"T1": "2026-11-09", "T2": "2026-10-26", "OTCE": null}; stocks 14754; weekly files kept 432, asked in the last run 0, unanswered 0
- `16:07:20` ✅ the dark-pool document is fresh: 14754 stocks, 432 weekly files kept
- `16:07:20` ✅ NVDA's own page carries its weeks (53)
## Stakes: the Schedule 13D / 13G bank

- `16:07:20` generated 2026-12-01T10:41:54+00:00; through 2026-11-30; 14213 filings on file, 34 read in the last run, 0 left; errors {}
- `16:07:20` ✅ the stakes bank is whole: 14213 filings, 0 left to read
## Stakes and insiders: the feed

- `16:07:20` generated 2026-11-30T21:37:12+00:00; as of {"stakes": "2026-11-27", "insiders": "2026-11-27"}; window {"since": "2026-10-16", "days": 45, "stake_history_days": 200}; counts {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "on_funds": 428, "by_what_companies": {"raised": 456, "amended": 1042, "cut": 361, "new activist stake": 117, "new passive stake": 1449, "unchanged": 165, "below 5%": 1509}, "insider_buys": 707, "insider_sells": 2920, "insider_on_funds": 75, "insider_bought": 751327031, "insider_sold": 7190332296}
- `16:07:20` ✅ the feed is fresh: 5527 stake filings, 3627 insider trades in its window
- `16:07:21` the insider engine's own document was written 2026-11-30T21:10:06+00:00 (18.9 h ago): the feed is as fresh as it
## More issuers: their own holdings files

- `16:07:21` ark          {"status": "ok", "funds_listed": 8, "asked_now": 8, "read_now": 8, "kept_now": 7, "unchanged": 1, "newest_day": "2026-12-01", "funds_on_newest_day": 7, "requests": 11, "bytes_read": 57840, "errors": {}, "not_read": [], "seconds": 2.0}
- `16:07:21` firsttrust   {"status": "ok", "funds_listed": 331, "asked_now": 331, "read_now": 331, "kept_now": 331, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 331, "requests": 331, "bytes_read": 112229026, "errors": {}, "not_read": [], "seconds": 33.6}
- `16:07:21` globalx      {"status": "ok", "funds_listed": 118, "asked_now": 118, "read_now": 116, "kept_now": 116, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 116, "requests": 118, "bytes_read": 860378, "errors": {"no header row with n, w": 2}, "not_read": ["BITS: no header row with n, w", "COMD: no header row with n, w"], "seconds": 10.5}
- `16:07:21` innovator    {"status": "ok", "funds_listed": 1, "asked_now": 1, "read_now": 179, "kept_now": 179, "unchanged": 0, "newest_day": "2026-12-01", "funds_on_newest_day": 179, "requests": 1, "bytes_read": 1238752, "errors": {}, "not_read": [], "seconds": 16.7}
- `16:07:21` kraneshares  {"status": "ok", "funds_listed": 26, "asked_now": 26, "read_now": 25, "kept_now": 25, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 25, "requests": 26, "bytes_read": 123972, "errors": {"status 404": 1}, "not_read": ["KRBN: status 404"], "seconds": 2.3}
- `16:07:21` proshares    {"status": "ok", "funds_listed": 160, "asked_now": 160, "read_now": 160, "kept_now": 160, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 160, "requests": 160, "bytes_read": 1986620, "errors": {}, "not_read": [], "seconds": 14.6}
- `16:07:21` ssga         {"status": "ok", "funds_listed": 188, "asked_now": 188, "read_now": 185, "kept_now": 27, "unchanged": 158, "newest_day": "2026-11-30", "funds_on_newest_day": 27, "requests": 188, "bytes_read": 10551493, "errors": {"status 404": 2, "no dated holdings in the workbook": 1}, "not_read": ["GLD: status 404", "GLDM: status 404", "MMK: no dated holdings in the workbook"], "seconds": 26.2}
- `16:07:21` vaneck       {"status": "ok", "funds_listed": 93, "asked_now": 93, "read_now": 92, "kept_now": 0, "unchanged": 92, "newest_day": "2026-11-27", "funds_on_newest_day": 92, "requests": 185, "bytes_read": 1296423, "errors": {"not a workbook": 1}, "not_read": ["OUNZ: not a workbook"], "seconds": 50.8}
- `16:07:21` vanguard     {"status": "nothing read", "funds_listed": 116, "asked_now": 2, "read_now": 0, "kept_now": 0, "unchanged": 0, "newest_day": null, "funds_on_newest_day": 0, "requests": 39, "bytes_read": 6966524, "errors": {"the service answered an error": 1, "a part of the fund only": 1}, "not_read": ["VXUS: the service answered an error", "BNDW: a part of the fund only"], "seconds": 76.0}
- `16:07:21` yieldmax     {"status": "ok", "funds_listed": 62, "asked_now": 62, "read_now": 62, "kept_now": 62, "unchanged": 0, "newest_day": "2026-12-01", "funds_on_newest_day": 62, "requests": 62, "bytes_read": 232545, "errors": {}, "not_read": [], "seconds": 5.8}
- `16:07:21` on file: 1273 funds, {"First Trust": 331, "State Street": 185, "Innovator": 179, "ProShares": 160, "Global X": 116, "Vanguard": 114, "VanEck": 92, "YieldMax": 62, "KraneShares": 26, "ARK": 8}; worth $10252.1bn; by what a line is {"Equity": 8693.7, "Fixed Income / Other bonds": 663.9, "Fixed Income / Treasury": 625.8, "Fixed Income / Agency and mortgage": 91.1, "Funds": 77.5, "Cash": 55.0, "Other": 23.6, "Options": 19.4, "Futures": 2.2, "Swaps": 0.0}; newest day 2026-12-01
- `16:07:21` ✅ the issuers bank is fresh: 9 issuers read, 1273 funds on file
- `16:07:21` ✅ funds' holdings in the warehouse: 1273 objects for 1273 funds
- `16:07:21` the universe (version 1.2.0, generated 2026-12-01T12:12:17+00:00) reads them: every asset class [('US stocks', 10144.4), ('Foreign stocks', 2725.9), ('Treasuries', 933.9), ('Agency, mortgage and asset-backed', 265.9), ('Municipal bonds', 228.7), ('Corporate and other bonds', 1079.2), ('Cash', 210.3), ('Swaps, futures and options', 170.0), ('Other funds', 144.6), ('Not told', 669.5)]
- `16:07:21` ✅ the universe's look-through carries every asset class (10 classes)
## Registered funds: N-PORT

- `16:07:21` generated 2026-11-30T23:52:04+00:00; period {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}; totals {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 304432696151, "stocks": 8060, "stocks_value": 25219844377809, "bought": 1882178945416, "sold": 1784646047622}; the SEC bank's newest N-PORT archives ['2026q2_nport.zip', '2026q3_nport.zip']
- `16:07:21` its state: archives ['2026q3_nport.zip', '2026q2_nport.zip'], updated 2026-11-30T23:52:04+00:00, 8065 documents' marks
- `16:07:21` ✅ the fund document is built from the newest archive on file (2026q3_nport.zip; the bank's newest ['2026q3_nport.zip']): 13900 funds, 8060 stocks
- `16:07:21` version 1.0.1; largest inflows against assets: [('Leverage Shares 2X Long SPCX Daily', 286.29), ('Tradr 2X Short SNDK Daily ETF', 256.11), ('Tradr 2X Long AAOI Daily ETF', 228.19), ('Tradr 2X Long AXTI Daily ETF', 228.18), ('Leverage Shares 2X Long CBRS Daily', 215.4)]
- `16:07:21` ✅ a flow is held against assets now or before it, whichever is larger: no outflow beyond -100%, no inflow in the thousands of percent; 32 inflows above 100% are funds worth less now than the money they took in (largest [('Leverage Shares 2X Long SPCX D', 286.29), ('Tradr 2X Short SNDK Daily ETF', 256.11)])
- `16:07:21` ✅ Apple's own page: 2108 funds hold it

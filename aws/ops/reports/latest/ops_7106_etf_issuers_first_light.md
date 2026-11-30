# 7106 - ten more issuers' holdings, every asset class: first light, 2026-11-30T18:17+00:00

**Status:** success  
**Duration:** 315.0s  
**Finished:** 2026-11-30T18:22:36+00:00  

## Data

| failed_checks | funds | issuers | newest | ran |
|---|---|---|---|---|
| 0 | 1273 | 10 | 2026-11-30 | 2026-11-30T18:17:23+00:00 |

## Log
## The function, its code, its schedule

- `18:17:21` justhodl-etf-issuers: python3.12, 1536 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T18:14:45
- `18:17:21` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'ei_parse.py']
- `18:17:22` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `18:17:22` ✅ the function and justhodl-etf-issuers-daily cron(26 11 * * ? *) (UTC, target justhodl-etf-issuers) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `18:17:22` ✅ manifest uploaded: 1059 entries + justhodl-etf-issuers-daily cron(26 11 * * ? *); backup backups/schedule-manifest/20261130T181722Z/ in the private bucket
## First light: one run

- `18:17:23` ONE run started by hand at 18:17:23 UTC (HTTP 202)
- `18:22:26` data/warm/etf-issuers/manifest.json was written 18:22:27 UTC, 303 s after the start
## What it wrote

- `18:22:35` ssga         {"status": "ok", "funds_listed": 188, "asked_now": 188, "read_now": 185, "kept_now": 185, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 185, "requests": 188, "bytes_read": 10553060, "errors": {"status 0": 2, "no dated holdings in the workbook": 1}, "not_read": ["GLD\u00ae: status 0", "GLDM\u00ae: status 0", "MMK: no dated holdings in the workbook"], "seconds": 23.1}
- `18:22:35` globalx      {"status": "ok", "funds_listed": 118, "asked_now": 118, "read_now": 116, "kept_now": 116, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 116, "requests": 118, "bytes_read": 857492, "errors": {"no header row with n, w": 2}, "not_read": ["BITS: no header row with n, w", "COMD: no header row with n, w"], "seconds": 4.5}
- `18:22:35` kraneshares  {"status": "ok", "funds_listed": 26, "asked_now": 26, "read_now": 26, "kept_now": 26, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 26, "requests": 26, "bytes_read": 125645, "errors": {}, "not_read": [], "seconds": 1.1}
- `18:22:35` proshares    {"status": "ok", "funds_listed": 160, "asked_now": 160, "read_now": 160, "kept_now": 160, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 160, "requests": 160, "bytes_read": 1984544, "errors": {}, "not_read": [], "seconds": 6.7}
- `18:22:35` ark          {"status": "ok", "funds_listed": 8, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 7, "requests": 11, "bytes_read": 57746, "errors": {}, "not_read": [], "seconds": 0.4}
- `18:22:35` yieldmax     {"status": "ok", "funds_listed": 62, "asked_now": 62, "read_now": 62, "kept_now": 62, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 62, "requests": 62, "bytes_read": 232549, "errors": {}, "not_read": [], "seconds": 2.3}
- `18:22:35` innovator    {"status": "ok", "funds_listed": 1, "asked_now": 1, "read_now": 179, "kept_now": 179, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 179, "requests": 1, "bytes_read": 1238859, "errors": {}, "not_read": [], "seconds": 7.3}
- `18:22:35` firsttrust   {"status": "ok", "funds_listed": 331, "asked_now": 331, "read_now": 331, "kept_now": 331, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 331, "requests": 331, "bytes_read": 112205129, "errors": {}, "not_read": [], "seconds": 36.2}
- `18:22:35` vaneck       {"status": "ok", "funds_listed": 93, "asked_now": 93, "read_now": 92, "kept_now": 92, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 92, "requests": 185, "bytes_read": 1296436, "errors": {"not a workbook": 1}, "not_read": ["OUNZ: not a workbook"], "seconds": 38.4}
- `18:22:35` vanguard     {"status": "ok", "funds_listed": 116, "asked_now": 116, "read_now": 114, "kept_now": 114, "unchanged": 0, "newest_day": "2026-10-31", "funds_on_newest_day": 77, "requests": 697, "bytes_read": 79015457, "errors": {"a part of the fund only": 2}, "not_read": ["VXUS: a part of the fund only", "BNDW: a part of the fund only"], "seconds": 170.2}
- `18:22:35` on file: {"funds": 1273, "by_issuer": {"First Trust": 331, "State Street": 185, "Innovator": 179, "ProShares": 160, "Global X": 116, "Vanguard": 114, "VanEck": 92, "YieldMax": 62, "KraneShares": 26, "ARK": 8}, "worth_usd": 10248750897620, "by_what_a_line_is_usd": {"Equity": 8691439761337, "Fixed Income / Other bonds": 663880485604, "Fixed Income / Treasury": 625721567608, "Fixed Income / Agency and mortgage": 91085424632, "Funds": 77250130780, "Cash": 54790844350, "Other": 23091302680, "Options": 19342963097, "Futures": 2164445642, "Swaps": -16028106}, "newest_day": "2026-11-30"}
- `18:22:35` ✅ 1273 funds' holdings are kept, from 10 issuers: {'First Trust': 331, 'State Street': 185, 'Innovator': 179, 'ProShares': 160, 'Global X': 116, 'Vanguard': 114, 'VanEck': 92, 'YieldMax': 62, 'KraneShares': 26, 'ARK': 8}; run 302.6 s
- `18:22:35` ✅ every asset class: stocks $8.69tn, bonds $1.38tn, cash $54.8bn
- `18:22:35` ✅ SPY as kept: 505 lines as of 2026-11-27 from State Street daily holdings workbook, no identifier column
- `18:22:35` ✅ the state lists the 1273 funds on file
## The run's own account

- `18:22:36` ✅ no error, timeout or memory failure in its log: []
- `18:22:36` ✅ justhodl-etf-issuers is lit

# 1. The run (in memory)

**Status:** success  
**Duration:** 112.3s  
**Finished:** 2026-11-30T04:31:33+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 546} | 107 |

## Log
- `04:31:28` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `04:31:28` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 3, "rows_added": 188, "restated": 0, "requests": 1, "bytes_read": 871909, "errors": {}, "seconds": 1.3, "ledger_bytes": 0}
- `04:31:28` ✅ ssga: 188 funds read, newest day 2026-11-27 (3 funds on it), 1 requests, 0.9 MB, 1 s
- `04:31:28` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 102436, "restated": 0, "requests": 191, "bytes_read": 10329082, "errors": {}, "seconds": 10.9, "ledger_bytes": 0}
- `04:31:28` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 10.3 MB, 11 s
- `04:31:28` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-27", "funds_on_newest_day": 138, "rows_added": 138, "restated": 0, "requests": 198, "bytes_read": 683236, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 15.4, "ledger_bytes": 0}
- `04:31:28` ✅ direxion: 138 funds read, newest day 2026-11-27 (138 funds on it), 198 requests, 0.7 MB, 15 s
- `04:31:28` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 7299, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.1, "ledger_bytes": 0}
- `04:31:28` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `04:31:28` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 251, "restated": 0, "requests": 401, "bytes_read": 125950, "errors": {"not this fund's document": 110, "holdings status 500": 40}, "seconds": 8.8, "ledger_bytes": 0}
- `04:31:28` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 401 requests, 0.1 MB, 9 s
- `04:31:28` ishares   {"status": "ok", "funds_in_ledger": 528, "funds_read_now": 546, "newest_day": "2026-11-27", "funds_on_newest_day": 546, "rows_added": 104026, "restated": 0, "requests": 26, "bytes_read": 148120075, "errors": {"workbook status 400": 6, "iShares workbook sheets": 1, "workbooks read": 18}, "seconds": 99.9, "ledger_bytes": 0}
- `04:31:28` ✅ ishares: 546 funds read, newest day 2026-11-27 (546 funds on it), 26 requests, 148.1 MB, 100 s
- `04:31:28` samples: {"ishares_workbook": {"fund": "IVV", "as_of": "2026-11-27", "shares": 1158450000.0, "holdings": 509, "history_days": 6675, "first_rows": [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "ccy": "USD"}, {"t": "NVDA", "n": "NVIDIA", "sector": "Information Technology", "cls": "Equity", "mv": 49025429483.92, "w": 5.78, "q": 325772008.0, "px": 150.49, "loc": "United States", "ccy": "USD"}], "history_head": [["2026-11-27", 731.388835, 1158450000.0, 847277395905.75], ["2026-11-25", 719.874874, 1157650000.0, 833363147886.1], ["2026-11-24", 721.692815, 1157550000.0, 835395518003.25]]}}
- `04:31:28` holdings kept: {'direxion': 138, 'ishares': 18}; whole run 107 s, peak memory 718 MB
# 2. Issuers' shares against ETF Global's

- `04:31:29` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `04:31:29` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `04:31:29` ssga      fund-days compared 186: equal within 0.01% on 69.4%, within 0.5% on 99.5%, a split apart on 0; furthest [('XLKM', '2026-11-25', 20197, 20000)]
- `04:31:29` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `04:31:29` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `04:31:29` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `04:31:29` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `04:31:29` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `04:31:29` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `04:31:29` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `04:31:29` ishares   fund-days compared 916: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `04:31:29` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 916 fund-days
# 3. One fund each, side by side

- `04:31:29` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `04:31:29` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `04:31:29` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `04:31:29` SPY: ssga 2026-11-25 nav 716.71 shares 1,064,574,737 (1 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `04:31:29` SOXL: direxion 2026-11-27 nav 36.57 shares 412,200,060 (1 days, 1 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `04:31:29` 156 funds' holdings in memory: {'Direxion daily file': 138, 'iShares fund download': 18}
- `04:31:30` ✅ no holdings row carries an identifier column; fields kept: {'t': 456, 'n': 468, 'q': 468, 'px': 462, 'mv': 468, 'w': 468, 'sector': 54, 'cls': 54, 'loc': 54, 'ccy': 54, 'mat': 12, 'cpn': 12}
- `04:31:30` IVV (iShares fund download) as of 2026-11-27, shares 1158450000.0, 509 rows; first [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "ccy": "USD"}]
- `04:31:30` SOXL (Direxion daily file) as of 2026-11-27, shares 412200060.0, 44 rows; first [{"t": "AMD", "n": "ADVANCED MICRO DEVICES", "q": 1945772.0, "px": 406.03, "mv": 790041805.16, "w": 5.9796479898}, {"t": "ADI", "n": "ANALOG DEVICES INC", "q": 1264923.0, "px": 333.105, "mv": 421352175.92, "w": 3.1891194558}]
# 5. What each tier covers

- `04:31:32` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `04:31:32` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$1.89tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `04:31:33` ✅ issuers' own figures cover $7.36tn in 1296 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

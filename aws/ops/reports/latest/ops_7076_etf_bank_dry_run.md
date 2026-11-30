# 1. The run (in memory)

**Status:** failure  
**Duration:** 350.5s  
**Finished:** 2026-11-30T04:05:07+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 5 | {'ishares': 561, 'ssga': 188, 'invesco': 251, 'proshares': 191, 'direxion': 138, 'fmp': 7299} | 347 |

## Log
- `04:05:03` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `04:05:03` ishares   {"status": "ok", "funds_in_ledger": 528, "funds_read_now": 561, "newest_day": "2026-11-27", "funds_on_newest_day": 561, "rows_added": 179243, "restated": 0, "requests": 41, "bytes_read": 215064464, "errors": {"workbook status 400": 6, "iShares workbook sheets": 1, "workbooks read": 33}, "seconds": 95.6, "ledger_bytes": 0}
- `04:05:03` ✅ ishares: 561 funds read, newest day 2026-11-27 (561 funds on it), 41 requests, 215.1 MB, 96 s
- `04:05:03` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 3, "rows_added": 188, "restated": 0, "requests": 1, "bytes_read": 871909, "errors": {}, "seconds": 0.2, "ledger_bytes": 0}
- `04:05:03` ✅ ssga: 188 funds read, newest day 2026-11-27 (3 funds on it), 1 requests, 0.9 MB, 0 s
- `04:05:03` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 251, "restated": 0, "requests": 612, "bytes_read": 153030, "errors": {"not this fund's document": 108, "status 0": 2}, "seconds": 238.0, "ledger_bytes": 0}
- `04:05:03` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 612 requests, 0.2 MB, 238 s
- `04:05:03` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 102436, "restated": 0, "requests": 191, "bytes_read": 10329082, "errors": {}, "seconds": 2.1, "ledger_bytes": 0}
- `04:05:03` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 10.3 MB, 2 s
- `04:05:03` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-27", "funds_on_newest_day": 138, "rows_added": 138, "restated": 0, "requests": 198, "bytes_read": 683236, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 5.8, "ledger_bytes": 0}
- `04:05:03` ✅ direxion: 138 funds read, newest day 2026-11-27 (138 funds on it), 198 requests, 0.7 MB, 6 s
- `04:05:03` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 7299, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `04:05:03` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `04:05:03` samples: {"ishares_workbook": {"fund": "IVV", "as_of": "2026-11-27", "shares": 1158450000.0, "holdings": 509, "history_days": 6675, "first_rows": [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "ccy": "USD"}, {"t": "NVDA", "n": "NVIDIA", "sector": "Information Technology", "cls": "Equity", "mv": 49025429483.92, "w": 5.78, "q": 325772008.0, "px": 150.49, "loc": "United States", "ccy": "USD"}], "history_head": [["2026-11-27", 731.388835, 1158450000.0, 847277395905.75], ["2026-11-25", 719.874874, 1157650000.0, 833363147886.1], ["2026-11-24", 721.692815, 1157550000.0, 835395518003.25]]}}
- `04:05:03` holdings kept: {'ishares': 33, 'invesco': 1, 'direxion': 138}; whole run 347 s, peak memory 718 MB
# 2. Issuers' shares against ETF Global's

- `04:05:04` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `04:05:04` ishares   fund-days compared 1270: equal within 0.01% on 51.8%, within 0.5% on 88.4%; furthest [('QUAL', '2026-10-28', 864200000, 216000000), ('QUAL', '2026-10-27', 864400000, 216050000), ('QUAL', '2026-10-29', 864000000, 216000000), ('QUAL', '2026-11-03', 865600000, 216450000)]
- `04:05:04` ✗ ishares: the issuer's shares and ETF Global's agree within 0.5% on 88.4% of 1270 fund-days
- `04:05:04` ssga      fund-days compared 186: equal within 0.01% on 38.2%, within 0.5% on 80.6%; furthest [('INKM', '2026-11-25', 2200119, 2020000), ('XRT', '2026-11-25', 9399955, 10300226), ('MYCK', '2026-11-25', 1400166, 1500000), ('QUS', '2026-11-25', 8140188, 8720000)]
- `04:05:04` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%; furthest []
- `04:05:04` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% on 100.0% of 220 fund-days
- `04:05:04` proshares fund-days compared 4060: equal within 0.01% on 68.6%, within 0.5% on 72.9%; furthest [('ANTU', '2026-11-23', 1040000, 40001), ('ANTY', '2026-11-23', 845000, 40001), ('ACSP', '2026-10-27', 2725000, 425001), ('ROM', '2026-11-05', 26175000, 8695000)]
- `04:05:04` ✗ proshares: the issuer's shares and ETF Global's agree within 0.5% on 72.9% of 4060 fund-days
- `04:05:04` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%; furthest []
- `04:05:04` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%; furthest []
# 3. Flows: the issuer's own history against ETF Global's

- `04:05:04` ✗ ishares: of 509 fund-days with a flow above $5 million, the two agree within 5% on 2.4% (median gap 96.78%); furthest [('QUAL', '2026-11-04', 11.4, 144369.9), ('SOXX', '2026-11-04', -360.8, 89459.1), ('EFV', '2026-11-04', 0.0, 30244.9), ('SOXX', '2026-11-09', -4438.6, 3700.8)]
- `04:05:04` ✗ proshares: of 559 fund-days with a flow above $5 million, the two agree within 5% on 1.3% (median gap 100.00%); furthest [('ROM', '2026-11-19', 0.0, 1885.3), ('SSO', '2026-11-05', 50.8, -859.3), ('TQQQ', '2026-11-23', -54.0, 839.4), ('TQQQ', '2026-11-06', 39.2, 837.7)]
- `04:05:04` IVV: ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact); fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `04:05:04` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `04:05:04` QQQ: invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact); fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact) | ETF Global 2026-11-27 shares 701,650,000
- `04:05:04` SPY: ssga 2026-11-25 nav 716.71 shares 1,064,574,737 (1 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `04:05:04` SOXL: direxion 2026-11-27 nav 36.57 shares 412,200,060 (1 days, 1 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `04:05:04` 172 funds' holdings in memory: {'iShares fund download': 33, 'Invesco holdings': 1, 'Direxion daily file': 138}
- `04:05:04` ✅ no holdings row carries an identifier column; fields kept: {'t': 488, 'n': 515, 'sector': 96, 'cls': 98, 'mv': 512, 'w': 515, 'q': 515, 'px': 501, 'loc': 96, 'ccy': 96, 'mat': 27, 'cpn': 27, 'type': 3}
- `04:05:04` IVV (iShares fund download) as of 2026-11-27, shares 1158450000.0, 509 rows; first [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "ccy": "USD"}]
- `04:05:04` QQQ (Invesco holdings) as of 2026-11-25, shares 701650000.0, 106 rows; first [{"t": "AAPL", "n": "Apple Inc", "w": 9.18488, "q": 114647031.0, "type": "Common Stock"}, {"t": "MSFT", "n": "Microsoft Corp", "w": 6.451754, "q": 58332575.0, "type": "Common Stock"}]
- `04:05:04` SOXL (Direxion daily file) as of 2026-11-27, shares 412200060.0, 44 rows; first [{"t": "AMD", "n": "ADVANCED MICRO DEVICES", "q": 1945772.0, "px": 406.03, "mv": 790041805.16, "w": 5.9796479898}, {"t": "ADI", "n": "ANALOG DEVICES INC", "q": 1264923.0, "px": 333.105, "mv": 421352175.92, "w": 3.1891194558}]
- `04:05:04` TLT (iShares fund download) as of 2026-11-27, shares 603600000.0, 49 rows; first [{"n": "TREASURY BOND", "sector": "Treasuries", "cls": "Fixed Income", "mv": 1977107893.65, "w": 4.03862, "q": 2206338400.0, "px": 89.46, "loc": "United States", "ccy": "USD", "mat": "2054-05-15", "cpn": 4.63}, {"n": "TREASURY BOND", "sector": "Treasuries", "cls": "Fixed Income", "mv": 1957167479.77, "w": 3.99789, "q": 2139408800.0, "px": 91.32, "loc": "United States", "ccy": "USD", "mat": "2055-05-15", "cpn": 4.75}]
# 5. What each tier covers

- `04:05:07` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `04:05:07` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$1.89tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `04:05:07` ✗ issuers' own figures cover $7.36tn of $22.27tn (33.0%) in 1296 funds; FMP's lagging shares cover the rest

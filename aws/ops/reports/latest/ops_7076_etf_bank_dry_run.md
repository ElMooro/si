# 1. The run (in memory)

**Status:** success  
**Duration:** 91.1s  
**Finished:** 2026-11-30T12:56:38+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 548} | 87 |

## Log
- `12:56:33` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `12:56:33` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 0, "restated": 0, "requests": 1, "bytes_read": 871913, "errors": {}, "seconds": 0.2, "ledger_bytes": 0}
- `12:56:33` ✅ ssga: 188 funds read, newest day 2026-11-27 (188 funds on it), 1 requests, 0.9 MB, 0 s
- `12:56:33` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 0, "restated": 0, "requests": 191, "bytes_read": 473645, "errors": {}, "seconds": 2.5, "ledger_bytes": 0}
- `12:56:33` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 0.5 MB, 2 s
- `12:56:33` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-30", "funds_on_newest_day": 138, "rows_added": 0, "restated": 0, "requests": 198, "bytes_read": 683292, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 8.8, "ledger_bytes": 0}
- `12:56:33` ✅ direxion: 138 funds read, newest day 2026-11-30 (138 funds on it), 198 requests, 0.7 MB, 9 s
- `12:56:33` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 0, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `12:56:33` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `12:56:33` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 0, "restated": 0, "requests": 373, "bytes_read": 125919, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 28}, "seconds": 4.7, "ledger_bytes": 0}
- `12:56:33` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 373 requests, 0.1 MB, 5 s
- `12:56:33` ishares   {"status": "ok", "funds_in_ledger": 528, "funds_read_now": 548, "newest_day": "2026-11-27", "funds_on_newest_day": 548, "rows_added": 62419, "restated": 0, "requests": 61, "bytes_read": 141956939, "errors": {"workbook status 400": 37, "iShares workbook sheets": 3, "workbooks read": 20}, "seconds": 80.4, "ledger_bytes": 0}
- `12:56:33` ✅ ishares: 548 funds read, newest day 2026-11-27 (548 funds on it), 61 requests, 142.0 MB, 80 s
- `12:56:33` samples: {"ishares_workbook": {"fund": "AOK", "as_of": "2026-11-27", "shares": 21550000.0, "holdings": 34953, "history_days": 4544, "first_rows": [{"t": "TMCXX", "n": "BLK Liquidity Temp Cash Inst #21", "sector": "Cash and/or Derivatives", "cls": "Money Market", "mv": 23410443.07, "w": 2.7011675046818224, "q": 23410443.0, "px": 1.0, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 4.07}, {"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 11916397.97, "w": 1.374949926115193, "q": 33236.0, "px": 358.54, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 0.0}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 8334325.59, "w": 0.9616396148433152, "q": 16910.0, "px": 492.85, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 0.0}], "history_head": [["2026-11-27", 40.124016, 21550000.0, 864672544.8], ["2026-11-25", 40.000201, 21350000.0, 854004291.35], ["2026-11-24", 39.916758, 21150000.0, 844239431.7]]}}
- `12:56:33` holdings kept: {'ishares': 20}; whole run 87 s, peak memory 907 MB
# 2. Issuers' shares against ETF Global's

- `12:56:34` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `12:56:34` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `12:56:34` ssga      fund-days compared 371: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `12:56:34` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `12:56:34` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `12:56:34` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `12:56:34` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `12:56:34` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `12:56:34` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `12:56:34` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `12:56:34` ishares   fund-days compared 6764: equal within 0.01% on 99.4%, within 0.5% on 99.5%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `12:56:34` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6764 fund-days
# 3. One fund each, side by side

- `12:56:34` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `12:56:34` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `12:56:34` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `12:56:34` SPY: ssga 2026-11-27 nav 728.14 shares 1,066,682,643 (2 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `12:56:34` SOXL: direxion 2026-11-30 nav 36.57 shares 422,600,060 (2 days, 2 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `12:56:34` 20 funds' holdings in memory: {'iShares fund download': 20}
- `12:56:34` ✅ no holdings row carries an identifier column; 20 funds' holdings new in this run; fields kept: {'t': 39, 'n': 60, 'sector': 60, 'cls': 60, 'mv': 60, 'w': 60, 'q': 60, 'px': 51, 'loc': 60, 'ccy': 60, 'mat': 30, 'cpn': 27}
- `12:56:34` ✅ no kept ticker or name carries an identifier-shaped word (0 found)
# 4b. Workbooks asked for and not read

- `12:56:34` not read: 40 funds, by reason {'workbook status 400': 37, 'iShares workbook sheets': 3}
- `12:56:34` which: BAIPX BASMX BDBKX BDBPX BDOAX BDOIX BDOKX BIIPX BITSX BKIPX BKTSX BMOAX BMOIX BMOPX BRGAX BRGKX BRGNX BRMAX BRMIX BRMKX BSMAX BSMIX BSMKX BSPAX BSPGX BSPIX BSPPX BSPSX BTMGX BTMKX BTMPX IAU IAUM MAIIX MASKX MDIIX MDSKX SLV WFBIX WFSPX
- `12:56:34` the next run would begin with: EWN ECH ISCV IBMP TOPT CMDY WSML ISCF HYGH IAT IXG IAK IBTM HEWJ INDY ETHB IBHF ILTB INRO IETC IBMR IBHG KSA IBHI EMHY
- `12:56:34` ✅ workbooks read in this run: 20 of 60 asked
- `12:56:34` ✅ none of the 40 funds not read is among the next run's first 40: a refusal waits its lap
- `12:56:34` manifest: workbooks_seen 263, workbooks_not_read 40
# 5. What each tier covers

- `12:56:38` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `12:56:38` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$1.89tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `12:56:38` ✅ issuers' own figures cover $7.36tn in 1296 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

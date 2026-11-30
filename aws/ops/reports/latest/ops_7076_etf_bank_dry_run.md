# 1. The run (in memory)

**Status:** success  
**Duration:** 467.6s  
**Finished:** 2026-11-30T14:33:52+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 544} | 463 |

## Log
- `14:33:47` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `14:33:47` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 0, "restated": 0, "requests": 1, "bytes_read": 871913, "errors": {}, "seconds": 0.5, "ledger_bytes": 0}
- `14:33:47` ✅ ssga: 188 funds read, newest day 2026-11-27 (188 funds on it), 1 requests, 0.9 MB, 0 s
- `14:33:47` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 0, "restated": 0, "requests": 191, "bytes_read": 473645, "errors": {}, "seconds": 8.3, "ledger_bytes": 0}
- `14:33:47` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 0.5 MB, 8 s
- `14:33:47` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-30", "funds_on_newest_day": 138, "rows_added": 0, "restated": 0, "requests": 198, "bytes_read": 683292, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 7.4, "ledger_bytes": 0}
- `14:33:47` ✅ direxion: 138 funds read, newest day 2026-11-30 (138 funds on it), 198 requests, 0.7 MB, 7 s
- `14:33:47` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 0, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `14:33:47` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `14:33:47` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 0, "restated": 0, "requests": 373, "bytes_read": 125951, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 28}, "seconds": 3.2, "ledger_bytes": 0}
- `14:33:47` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 373 requests, 0.1 MB, 3 s
- `14:33:47` ishares   {"status": "ok", "funds_in_ledger": 484, "funds_read_now": 544, "newest_day": "2026-11-27", "funds_on_newest_day": 544, "rows_added": 184322, "restated": 0, "requests": 61, "bytes_read": 244142267, "errors": {"not an ETF, left out": 44, "not an ETF, taken out of the ledger": 44, "workbooks read": 60}, "seconds": 456.5, "ledger_bytes": 0}
- `14:33:47` ✅ ishares: 544 funds read, newest day 2026-11-27 (544 funds on it), 61 requests, 244.1 MB, 456 s
- `14:33:47` samples: {"ishares_workbook": {"fund": "IAU", "as_of": null, "shares": null, "holdings": 0, "history_days": 5496, "first_rows": [], "history_head": [["2026-11-27", 68.285213, 785600000.0, 53644863332.8], ["2026-11-25", 65.126272, 786100000.0, 51195762419.2], ["2026-11-24", 68.079863, 786600000.0, 53551620235.8]]}}
- `14:33:47` holdings kept: {'ishares': 57}; whole run 463 s, peak memory 907 MB
# 2. Issuers' shares against ETF Global's

- `14:33:48` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `14:33:48` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `14:33:48` ssga      fund-days compared 372: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `14:33:48` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `14:33:48` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `14:33:48` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:33:48` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `14:33:48` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `14:33:48` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:33:48` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `14:33:48` ishares   fund-days compared 7724: equal within 0.01% on 99.5%, within 0.5% on 99.5%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `14:33:48` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 7724 fund-days
# 3. One fund each, side by side

- `14:33:48` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `14:33:48` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `14:33:48` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `14:33:48` SPY: ssga 2026-11-27 nav 728.14 shares 1,066,682,643 (2 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `14:33:48` SOXL: direxion 2026-11-30 nav 36.57 shares 422,600,060 (2 days, 2 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `14:33:48` 57 funds' holdings in memory: {'iShares fund download': 57}
- `14:33:48` ✅ no holdings row carries an identifier column; 57 funds' holdings new in this run; fields kept: {'t': 102, 'n': 171, 'sector': 168, 'cls': 171, 'mv': 171, 'w': 171, 'q': 171, 'px': 138, 'loc': 168, 'exch': 168, 'ccy': 168, 'mat': 78, 'cpn': 72}
- `14:33:48` ✅ no kept ticker or name carries an identifier-shaped word (0 found)
- `14:33:49` where equity lines placed in the United States trade: {'NYSE': 3466, 'NASDAQ': 2478, 'NO MARKET (E.G. UNLISTED)': 22, 'Nyse Mkt Llc': 19, 'TXE': 16, 'Cboe BZX': 4, 'None': 4, 'Toronto Stock Exchange': 1}
- `14:33:49` where equity lines placed abroad trade: {'Tokyo Stock Exchange': 2060, 'National Stock Exchange Of India': 1223, 'Hong Kong Exchanges And Clearing Ltd': 663, 'Toronto Stock Exchange': 558, 'London Stock Exchange': 548, 'Asx - All Markets': 468, 'Shanghai Stock Exchange': 466, 'Taiwan Stock Exchange': 366, 'Shenzhen Stock Exchange': 328, 'Nasdaq Omx Nordic': 297, 'Korea Exchange (Stock Market)': 287, 'Xetra': 277, 'Tel Aviv Stock Exchange': 273, 'Nyse Euronext - Euronext Paris': 247}
- `14:33:49` ✅ a line of an iShares workbook is kept with the exchange it trades on
# 4b. Workbooks asked for and not read

- `14:33:49` not read: 0 funds, by reason {}
- `14:33:49` which: 
- `14:33:49` the next run would begin with: CMBS IBMS EZA ENOR SIZE REM XJH GNMA HEZU POWR QTOP MXI IBTP CSHP EVUS CEMB UAE GOVZ IEZ BLCV BIDD HAWX HYBB LQDW ICOP
- `14:33:49` ✅ workbooks read in this run: 60 of 60 asked
- `14:33:49` ✅ none of the 0 funds not read is among the next run's first 40: a refusal waits its lap
- `14:33:49` ✅ the iShares ledger holds no mutual fund's share class (0 found); the catalogue named 44, 44 taken out of the ledger
- `14:33:49` IAU: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:33:49` SLV: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:33:49` IAUM: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:33:49` ✅ the metal trusts' history of shares is read from a workbook without a holdings sheet
- `14:33:49` manifest: workbooks_seen 303, workbooks_not_read 0
# 4c. What the catalogue calls each fund, and the funds whose workbook has other sheets

- `14:33:49` catalogue: status 200, 528 entries, 44 with a mutual fund's ticker (five letters ending in X); refused workbooks among them: 0 of 0
- `14:33:49` fields: aladdinAssetClass aladdinAssetClassCode aladdinCountry aladdinCountryCode aladdinEsgClassification aladdinEsgClassificationCode aladdinMarketType aladdinMarketTypeCode aladdinRegion aladdinRegionCode aladdinSubAssetClass aladdinSubAssetClassCode bidPrice cleanDuration dailyPerformanceYearToDate effectiveDuration esg.alternatives esg.suiteCategory esg.suiteCategoryCode fees fundName fxHedgedYield glsDoc inceptionDate investmentStyle investmentStyleCode investorClassName localExchangeTicker mgt modelOad modelOad_effectiveDuration navAmount navAmountAsOf navAnnualisedAsOf navFiveYearAnnualized navOneYearAnnualized navPerfAsOf navSinceInceptionAnnualized navTenYearAnnualized navThreeYearAnnualized navYearToDate netr oneWeekSecYield oneWeekUnsubsidizedSecYield optionAdjustedSpread optionAdjustedSpreadAsOf portfolioId priceFiveYearAnnualized priceOneYearAnnualized priceSinceInceptionAnnualized priceTenYearAnnualized priceThreeYearAnnualized priceYearAsOf priceYearToDate productPageUrl productRange productRangeCode productType productView quarterlyNavAsOf quarterlyNavFiveYearAnnualized quarterlyNavOneYearAnnualized quarterlyNavSinceInceptionAnnualized quarterlyNavTenYearAnnualized quarterlyNavThreeYearAnnualized quarterlyNavYearToDate quarterlyPriceAsOf quarterlyPriceFiveYearAnnualized quarterlyPriceOneYearAnnualized quarterlyPriceSinceInceptionAnnualized quarterlyPriceTenYearAnnualized quarterlyPriceThreeYearAnnualized quarterlyPriceYearToDate ter ter_ocf thirtyDaySecYield thirtyDaySecYieldAsOf totalNetAssets totalNetAssetsFund totalNetAssetsFundAsOf twelveMonTrlYield twelveMonTrlYieldAsOf unsubsidizedYield weightedAvgYieldToMaturity yieldToWorst yieldToWorstAsOf
- `14:33:49`   aladdinAssetClass: IVV "Equity" | BAIPX "Fixed Income"
- `14:33:49`     all entries (fund-like ticker, value): {(False, '"Equity"'): 292, (False, '"Fixed Income"'): 153, (True, '"Equity"'): 30, (False, '"Multi Asset"'): 18, (True, '"Fixed Income"'): 11, (False, '"Real Estate"'): 8, (False, '"Commodity"'): 7, (False, '"Digital Assets"'): 4, (True, '"Real Estate"'): 3, (False, '"Cash"'): 2}
- `14:33:49`   aladdinAssetClassCode: IVV "43511" | BAIPX "43515"
- `14:33:49`     all entries (fund-like ticker, value): {(False, '"43511"'): 292, (False, '"43515"'): 153, (True, '"43511"'): 30, (False, '"43521"'): 18, (True, '"43515"'): 11, (False, '"43530"'): 8, (False, '"43525"'): 7, (False, '"62183"'): 4, (True, '"43530"'): 3, (False, '"43518"'): 2}
- `14:33:49`   aladdinSubAssetClass: IVV "Large Cap" | BAIPX "Inflation"
- `14:33:49`   aladdinSubAssetClassCode: IVV "43580" | BAIPX "43573"
- `14:33:49`   investorClassName: IVV " " | BAIPX "Investor A"
- `14:33:49`     all entries (fund-like ticker, value): {(False, '" "'): 475, (True, '"Institutional"'): 12, (True, '"Class K"'): 12, (True, '"Investor A"'): 12, (False, '"US Class"'): 6, (True, '"Investor P"'): 5, (True, '"Class G"'): 2, (False, '"USD"'): 2, (False, '"New York (NYSE) (Arc"'): 1, (True, '"Service"'): 1}
- `14:33:49`   localExchangeTicker: IVV "IVV" | BAIPX "BAIPX"
- `14:33:49`   productPageUrl: IVV "/us/products/239726/ishares-core-s-p-500-etf" | BAIPX "/us/products/282302/ishares-short-term-tips-bond-index-fund"
- `14:33:49`   productRange: IVV [["Core", "Equity"], ["US Equity Size & Style", "S&P"]] | BAIPX null
- `14:33:49`   productRangeCode: IVV [["2", "3"], ["59", "60"]] | BAIPX null
- `14:33:49`   productType: IVV "ISHARES_FUND_DATA" | BAIPX "BLK_MUTUAL_FUND_DATA"
- `14:33:49`     all entries (fund-like ticker, value): {(False, '"ISHARES_FUND_DATA"'): 484, (True, '"BLK_MUTUAL_FUND_DATA"'): 44}
- `14:33:49`   productView: IVV ["etf"] | BAIPX ["mutualFund"]
- `14:33:49`     all entries (fund-like ticker, value): {(False, '["etf"]'): 484, (True, '["mutualFund"]'): 44}
- `14:33:49` published universe: 5962 funds, columns ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee', 'note']
- `14:33:49` published universe: 0 of them carry a mutual fund's ticker; assets $0.0bn; sources {}; first []
- `14:33:49` published universe: funds from their issuers $4.48tn; without those tickers $4.48tn
# 5. What each tier covers

- `14:33:52` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `14:33:52` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$2.04tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `14:33:52` ✅ issuers' own figures cover $7.50tn in 1252 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

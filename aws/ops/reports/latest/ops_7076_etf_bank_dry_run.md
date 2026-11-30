# 1. The run (in memory)

**Status:** success  
**Duration:** 592.5s  
**Finished:** 2026-11-30T14:20:21+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 544} | 551 |

## Log
- `14:19:40` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `14:19:40` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 0, "restated": 0, "requests": 1, "bytes_read": 871913, "errors": {}, "seconds": 0.7, "ledger_bytes": 0}
- `14:19:40` ✅ ssga: 188 funds read, newest day 2026-11-27 (188 funds on it), 1 requests, 0.9 MB, 1 s
- `14:19:40` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 0, "restated": 0, "requests": 191, "bytes_read": 473645, "errors": {}, "seconds": 8.2, "ledger_bytes": 0}
- `14:19:40` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 0.5 MB, 8 s
- `14:19:40` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-30", "funds_on_newest_day": 138, "rows_added": 0, "restated": 0, "requests": 198, "bytes_read": 683292, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 20.3, "ledger_bytes": 0}
- `14:19:40` ✅ direxion: 138 funds read, newest day 2026-11-30 (138 funds on it), 198 requests, 0.7 MB, 20 s
- `14:19:40` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 0, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `14:19:40` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `14:19:40` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 0, "restated": 0, "requests": 373, "bytes_read": 125951, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 28}, "seconds": 35.5, "ledger_bytes": 0}
- `14:19:40` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 373 requests, 0.1 MB, 36 s
- `14:19:40` ishares   {"status": "ok", "funds_in_ledger": 484, "funds_read_now": 544, "newest_day": "2026-11-27", "funds_on_newest_day": 544, "rows_added": 184322, "restated": 0, "requests": 61, "bytes_read": 244142267, "errors": {"not an ETF, left out": 44, "not an ETF, taken out of the ledger": 44, "workbooks read": 60}, "seconds": 544.8, "ledger_bytes": 0}
- `14:19:40` ✅ ishares: 544 funds read, newest day 2026-11-27 (544 funds on it), 61 requests, 244.1 MB, 545 s
- `14:19:40` samples: {"ishares_workbook": {"fund": "IAU", "as_of": null, "shares": null, "holdings": 0, "history_days": 5496, "first_rows": [], "history_head": [["2026-11-27", 68.285213, 785600000.0, 53644863332.8], ["2026-11-25", 65.126272, 786100000.0, 51195762419.2], ["2026-11-24", 68.079863, 786600000.0, 53551620235.8]]}}
- `14:19:40` holdings kept: {'ishares': 57}; whole run 551 s, peak memory 909 MB
# 2. Issuers' shares against ETF Global's

- `14:19:41` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `14:19:41` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `14:19:41` ssga      fund-days compared 372: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `14:19:41` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `14:19:41` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `14:19:41` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:19:41` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `14:19:41` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `14:19:41` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:19:41` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `14:19:41` ishares   fund-days compared 7724: equal within 0.01% on 99.5%, within 0.5% on 99.5%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `14:19:41` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 7724 fund-days
# 3. One fund each, side by side

- `14:19:41` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `14:19:41` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `14:19:41` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `14:19:41` SPY: ssga 2026-11-27 nav 728.14 shares 1,066,682,643 (2 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `14:19:41` SOXL: direxion 2026-11-30 nav 36.57 shares 422,600,060 (2 days, 2 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `14:19:41` 57 funds' holdings in memory: {'iShares fund download': 57}
- `14:19:41` ✅ no holdings row carries an identifier column; 57 funds' holdings new in this run; fields kept: {'t': 102, 'n': 171, 'sector': 168, 'cls': 171, 'mv': 171, 'w': 171, 'q': 171, 'px': 138, 'loc': 168, 'ccy': 168, 'mat': 78, 'cpn': 72}
- `14:19:41` ✅ no kept ticker or name carries an identifier-shaped word (0 found)
# 4b. Workbooks asked for and not read

- `14:19:41` not read: 0 funds, by reason {}
- `14:19:41` which: 
- `14:19:41` the next run would begin with: CMBS IBMS EZA ENOR SIZE REM XJH GNMA HEZU POWR QTOP MXI IBTP CSHP EVUS CEMB UAE GOVZ IEZ BLCV BIDD HAWX HYBB LQDW ICOP
- `14:19:41` ✅ workbooks read in this run: 60 of 60 asked
- `14:19:41` ✅ none of the 0 funds not read is among the next run's first 40: a refusal waits its lap
- `14:19:41` ✅ the iShares ledger holds no mutual fund's share class (0 found); the catalogue named 44, 44 taken out of the ledger
- `14:19:41` IAU: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:19:41` SLV: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:19:41` IAUM: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:19:41` ✅ the metal trusts' history of shares is read from a workbook without a holdings sheet
- `14:19:41` manifest: workbooks_seen 303, workbooks_not_read 0
# 4c. What the catalogue calls each fund, and the funds whose workbook has other sheets

- `14:19:42` catalogue: status 200, 528 entries, 44 with a mutual fund's ticker (five letters ending in X); refused workbooks among them: 0 of 0
- `14:19:42` fields: aladdinAssetClass aladdinAssetClassCode aladdinCountry aladdinCountryCode aladdinEsgClassification aladdinEsgClassificationCode aladdinMarketType aladdinMarketTypeCode aladdinRegion aladdinRegionCode aladdinSubAssetClass aladdinSubAssetClassCode bidPrice cleanDuration dailyPerformanceYearToDate effectiveDuration esg.alternatives esg.suiteCategory esg.suiteCategoryCode fees fundName fxHedgedYield glsDoc inceptionDate investmentStyle investmentStyleCode investorClassName localExchangeTicker mgt modelOad modelOad_effectiveDuration navAmount navAmountAsOf navAnnualisedAsOf navFiveYearAnnualized navOneYearAnnualized navPerfAsOf navSinceInceptionAnnualized navTenYearAnnualized navThreeYearAnnualized navYearToDate netr oneWeekSecYield oneWeekUnsubsidizedSecYield optionAdjustedSpread optionAdjustedSpreadAsOf portfolioId priceFiveYearAnnualized priceOneYearAnnualized priceSinceInceptionAnnualized priceTenYearAnnualized priceThreeYearAnnualized priceYearAsOf priceYearToDate productPageUrl productRange productRangeCode productType productView quarterlyNavAsOf quarterlyNavFiveYearAnnualized quarterlyNavOneYearAnnualized quarterlyNavSinceInceptionAnnualized quarterlyNavTenYearAnnualized quarterlyNavThreeYearAnnualized quarterlyNavYearToDate quarterlyPriceAsOf quarterlyPriceFiveYearAnnualized quarterlyPriceOneYearAnnualized quarterlyPriceSinceInceptionAnnualized quarterlyPriceTenYearAnnualized quarterlyPriceThreeYearAnnualized quarterlyPriceYearToDate ter ter_ocf thirtyDaySecYield thirtyDaySecYieldAsOf totalNetAssets totalNetAssetsFund totalNetAssetsFundAsOf twelveMonTrlYield twelveMonTrlYieldAsOf unsubsidizedYield weightedAvgYieldToMaturity yieldToWorst yieldToWorstAsOf
- `14:19:42`   aladdinAssetClass: IVV "Equity" | BAIPX "Fixed Income"
- `14:19:42`     all entries (fund-like ticker, value): {(False, '"Equity"'): 292, (False, '"Fixed Income"'): 153, (True, '"Equity"'): 30, (False, '"Multi Asset"'): 18, (True, '"Fixed Income"'): 11, (False, '"Real Estate"'): 8, (False, '"Commodity"'): 7, (False, '"Digital Assets"'): 4, (True, '"Real Estate"'): 3, (False, '"Cash"'): 2}
- `14:19:42`   aladdinAssetClassCode: IVV "43511" | BAIPX "43515"
- `14:19:42`     all entries (fund-like ticker, value): {(False, '"43511"'): 292, (False, '"43515"'): 153, (True, '"43511"'): 30, (False, '"43521"'): 18, (True, '"43515"'): 11, (False, '"43530"'): 8, (False, '"43525"'): 7, (False, '"62183"'): 4, (True, '"43530"'): 3, (False, '"43518"'): 2}
- `14:19:42`   aladdinSubAssetClass: IVV "Large Cap" | BAIPX "Inflation"
- `14:19:42`   aladdinSubAssetClassCode: IVV "43580" | BAIPX "43573"
- `14:19:42`   investorClassName: IVV " " | BAIPX "Investor A"
- `14:19:42`     all entries (fund-like ticker, value): {(False, '" "'): 475, (True, '"Institutional"'): 12, (True, '"Class K"'): 12, (True, '"Investor A"'): 12, (False, '"US Class"'): 6, (True, '"Investor P"'): 5, (True, '"Class G"'): 2, (False, '"USD"'): 2, (False, '"New York (NYSE) (Arc"'): 1, (True, '"Service"'): 1}
- `14:19:42`   localExchangeTicker: IVV "IVV" | BAIPX "BAIPX"
- `14:19:42`   productPageUrl: IVV "/us/products/239726/ishares-core-s-p-500-etf" | BAIPX "/us/products/282302/ishares-short-term-tips-bond-index-fund"
- `14:19:42`   productRange: IVV [["Core", "Equity"], ["US Equity Size & Style", "S&P"]] | BAIPX null
- `14:19:42`   productRangeCode: IVV [["2", "3"], ["59", "60"]] | BAIPX null
- `14:19:42`   productType: IVV "ISHARES_FUND_DATA" | BAIPX "BLK_MUTUAL_FUND_DATA"
- `14:19:42`     all entries (fund-like ticker, value): {(False, '"ISHARES_FUND_DATA"'): 484, (True, '"BLK_MUTUAL_FUND_DATA"'): 44}
- `14:19:42`   productView: IVV ["etf"] | BAIPX ["mutualFund"]
- `14:19:42`     all entries (fund-like ticker, value): {(False, '["etf"]'): 484, (True, '["mutualFund"]'): 44}
- `14:19:42` published universe: 5962 funds, columns ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee', 'note']
- `14:19:42` published universe: 0 of them carry a mutual fund's ticker; assets $0.0bn; sources {}; first []
- `14:19:42` published universe: funds from their issuers $4.48tn; without those tickers $4.48tn
- `14:19:51` IEFA: status 200, 2650 lines; columns ['Ticker', 'Name', 'Sector', 'Asset Class', 'Market Value', 'Weight (%)', 'Notional Value', 'Quantity', 'Price', 'Location', 'Exchange', 'Currency', 'FX Rate', 'Accrual Date']
- `14:19:51`     ["ASML", "ASML HOLDING", "Information Technology", "Equity", "3898480423.23", "2.11211", "3898480423.23", "2974687", "1310.55", "Netherlands", "Euronext Amsterdam", "USD", "0.91412", "--"]
- `14:19:51`     ["AIR", "AIRBUS GROUP", "Industrials", "Equity", "973105994.08", "0.52721", "973105994.08", "4544935", "214.11", "France", "Nyse Euronext - Euronext Paris", "USD", "0.91412", "--"]
- `14:19:51`     ["TRN", "TERNA RETE ELETTRICA NAZIONALE", "Utilities", "Equity", "110805518.81", "0.06003", "110805518.81", "10619567", "10.43", "Italy", "Borsa Italiana", "USD", "0.91412", "--"]
- `14:19:51`     ["NHC", "NEW HOPE CORPORATION LTD", "Energy", "Equity", "13789473.18", "0.00747", "13789473.18", "4078788", "3.38", "Australia", "Asx - All Markets", "USD", "1.50557", "--"]
- `14:19:51`     ["TRN", "TRAINLINE PLC", "Consumer Discretionary", "Equity", *** "0.00445", *** "3266875", "2.51", "United Kingdom", "London Stock Exchange", "USD", "0.76304", "--"]
- `14:19:51`     ["AIR", "AIR NEW ZEALAND LTD", "Industrials", "Equity", *** "0.00067", *** "6037094", "0.2", "New Zealand", "New Zealand Exchange Ltd", "USD", "1.83083", "--"]
- `14:19:51`     Asset Class: {'Equity': 2625, 'Cash': 16, 'Cash Collateral and Margins': 4, 'Futures': 4, 'Money Market': 1}
- `14:19:51`     Exchange: {'Tokyo Stock Exchange': 913, 'London Stock Exchange': 256, 'Asx - All Markets': 225, 'Nasdaq Omx Nordic': 155, 'Xetra': 143, 'Nyse Euronext - Euronext Paris': 133, 'SIX Swiss Exchange': 107, 'Tel Aviv Stock Exchange': 107, 'Borsa Italiana': 80}
- `14:19:51`     Currency: {'USD': 2650}
- `14:19:51`     Location: {'Japan': 916, 'United Kingdom': 259, 'Australia': 227, 'Sweden': 161, 'Germany': 144, 'France': 135, 'Israel': 123, 'Switzerland': 108, 'Hong Kong': 84}
- `14:20:00` IEMG: status 200, 3012 lines; columns ['Ticker', 'Name', 'Type', 'Sector', 'Asset Class', 'Market Value', 'Weight (%)', 'Notional Value', 'Quantity', 'Price', 'Location', 'Exchange', 'Currency', 'FX Rate', 'Accrual Date']
- `14:20:00`     ["PDD", "PDD HOLDINGS ADS", "EQUITY", "Consumer Discretionary", "Equity", "527651109.97", "0.37911", "527651109.97", "5966879", "88.43", "China", "NASDAQ", "USD", "1", "--"]
- `14:20:00`     ["PFC", "POWER FINANCE CORPORATION LTD", "EQUITY", "Financials", "Equity", "55368857.96", "0.03978", "55368857.96", "15706564", "3.53", "India", "National Stock Exchange Of India", "USD", "92.9875", "--"]
- `14:20:00`     ["CNH", "CNH CASH", "CASH", "Cash and/or Derivatives", "Cash", "25035219.61", "0.01799", "25035219.61", *** "15.03", "China", "--", "USD", "6.6553", "Dec 31, 1989"]
- `14:20:00`     ["NXST", "NEXUS SELECT TRUST REIT UNITS", "EQUITY", "Real Estate", "Equity", "15813846.29", "0.01136", "15813846.29", "9045273", "1.75", "India", "National Stock Exchange Of India", "USD", "92.9875", "--"]
- `14:20:00`     Asset Class: {'Equity': 2821, 'FX': 158, 'Cash': 30, 'Money Market': 1, 'Cash Collateral and Margins': 1, 'Futures': 1}
- `14:20:00`     Exchange: {'National Stock Exchange Of India': 571, 'Hong Kong Exchanges And Clearing Ltd': 344, 'Taiwan Stock Exchange': 295, 'Shanghai Stock Exchange': 246, 'Korea Exchange (Stock Market)': 214, '--': 191, 'Shenzhen Stock Exchange': 173, 'Saudi Stock Exchange': 102, 'XBSP': 96}
- `14:20:00`     Currency: {'USD': 3012}
- `14:20:00`     Location: {'China': 786, 'India': 582, 'Taiwan': 354, 'Korea (South)': 285, 'United States': 159, 'Brazil': 106, 'Saudi Arabia': 105, 'Malaysia': 77, 'South Africa': 70}
- `14:20:07` BINC: status 200, 4711 lines; columns ['Ticker', 'Name', 'Type', 'Sector', 'Asset Class', 'Market Value', 'Weight (%)', 'Notional Value', 'Quantity', 'Par Value', 'Price', 'Location', 'Exchange', 'Currency', 'Duration', 'YTM (%)', 'FX Rate', 'Maturity', 'Coupon (%)', 'Mod. Duration', 'Yield to Call (%)', 'Yield to Worst (%)', 'Real Duration', 'Real YTM (%)', 'Market Currency', 'Accrual Date', 'Effective Date', 'Strike price']
- `14:20:07`     ["NXST", "NEXSTAR MEDIA INC 144A", "BND", "Corporates", "Fixed Income", *** "0.03575", *** "6207000", "6207000", "98.74", "United States", "--", "USD", "4.53", "7.47", "1", "Apr 15, 2034", "7.25", "5.58", "--", "7.47", "5.58", "7.47", "USD", "Apr 02, 2026", "Apr 02, 2026", "--"]
- `14:20:07`     ["ECPG", "ENCORE CAPITAL GROUP INC. RegS", "BND", "Corporates", "Fixed Income", *** "0.03346", *** "4445000", "4445000", "127.45", "United States", "--", "USD", "1.28", "6.18", "0.76304", "Jun 01, 2028", "4.25", "1.4", "--", "6.18", "1.4", "6.18", "GBP", "Jun 01, 2021", "Jun 01, 2021", "--"]
- `14:20:07`     ["NXST", "NEXSTAR MEDIA INC 144A", "BND", "Corporates", "Fixed Income", *** "0.0161", *** "2795000", "2795000", "98.28", "United States", "--", "USD", "4.42", "6.82", "1", "Sep 15, 2033", "6.5", "5.34", "--", "6.82", "5.34", "6.82", "USD", "Mar 25, 2026", "Mar 25, 2026", "--"]
- `14:20:07`     ["ECPG", "ENCORE CAPITAL GROUP INC 144A", "BND", "Corporates", "Fixed Income", *** "0.01351", *** "2239000", "2239000", "104.03", "United States", "--", "USD", "1.78", "7.16", "1", "May 15, 2030", "8.5", "2.97", "--", "6.7", "2.2", "6.7", "USD", "May 21, 2024", "May 21, 2024", "--"]
- `14:20:07`     ["ECPG", "ENCORE CAPITAL GROUP INC 144A", "BND", "Corporates", "Fixed Income", *** "0.01159", *** "2021000", "2021000", "98.38", "United States", "--", "USD", "3.16", "7.06", "1", "Apr 15, 2031", "6.63", "3.71", "--", "7.06", "3.71", "7.06", "USD", "Oct 01, 2025", "Oct 01, 2025", "--"]
- `14:20:07`     ["ECPG", "ENCORE CAPITAL GROUP INC 144A", "BND", "Corporates", "Fixed Income", *** "0.00811", *** "1388000", "1388000", "97.68", "United States", "--", "USD", "3.72", "7.14", "1", "Jun 01, 2032", "6.63", "4.38", "--", "7.14", "4.38", "7.14", "USD", "May 22, 2026", "May 22, 2026", "--"]
- `14:20:07`     ["NXST", "NEXSTAR MEDIA INC 144A", "BND", "Corporates", "Fixed Income", *** "0.00602", *** "1062000", "1062000", "97.64", "United States", "--", "USD", "1.69", "6.06", "1", "Nov 01, 2028", "4.75", "1.8", "--", "6.06", "1.8", "6.06", "USD", "Sep 25, 2020", "Sep 25, 2020", "--"]
- `14:20:07`     Asset Class: {'Fixed Income': 4046, 'Swaps': 250, 'Forwards': 230, 'Other Derivatives': 57, 'Cash': 56, 'Cash Collateral and Margins': 37, 'Futures': 18, 'Equity': 9, 'FX': 4}
- `14:20:07`     Exchange: {'--': 4682, 'Eurex Deutschland': 7, 'Chicago Board Of Trade': 6, 'NO MARKET (E.G. UNLISTED)': 5, 'OPQ': 3, 'NYSE Arca': 2, 'Chicago Mercantile Exchange': 2, 'NYSE': 1, 'Asx - Trade24': 1}
- `14:20:07`     Market Currency: {'USD': 3213, 'EUR': 706, 'GBP': 334, 'AUD': 82, 'BRL': 73, 'MXN': 44, 'PLN': 33, 'JPY': 32, 'HUF': 28}
- `14:20:07`     Currency: {'USD': 4711}
- `14:20:07`     Location: {'United States': 2739, 'United Kingdom': 357, 'Germany': 125, 'Australia': 98, 'Cayman Islands': 96, 'Brazil': 92, 'Italy': 82, 'France': 82, 'Japan': 69}
- `14:20:12` IALT: status 200, 2232 lines; columns ['Ticker', 'Name', 'Type', 'Sector', 'Asset Class', 'Market Value', 'Weight (%)', 'Notional Value', 'Quantity', 'Par Value', 'Price', 'Location', 'Exchange', 'Currency', 'Duration', 'YTM (%)', 'FX Rate', 'Maturity', 'Coupon (%)', 'Yield to Call (%)', 'Yield to Worst (%)', 'Real Duration', 'Real YTM (%)', 'Accrual Date', 'Effective Date']
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", *** "0.01334", *** "2594177000", "2594177000", "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Sep 08, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "343128.78", "0.00434", "343128.78", *** *** "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Oct 09, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "305957.63", "0.00387", "305957.63", "1831062000", "1831062000", "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Sep 22, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "133557.21", "0.00169", "133557.21", "1289998000", "1289998000", "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Nov 18, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "76181.58", "0.00096", "76181.58", *** *** "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Sep 14, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "72351.1", "0.00092", "72351.1", *** *** "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Oct 28, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "58554.74", "0.00074", "58554.74", *** *** "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Nov 25, 2026"]
- `14:20:12`     ["CNH", "CNH/USD", "FWRD", "Cash and/or Derivatives", "Forwards", "55787.9", "0.00071", "55787.9", *** *** "1", "United States", "--", "USD", "0", "--", "6.64747", "Dec 16, 2026", "0", "--", "--", "0", "--", "--", "Sep 23, 2026"]
- `14:20:12`     Asset Class: {'Equity': 1575, 'Forwards': 497, 'Cash': 42, 'Swaps': 37, 'Futures': 37, 'Cash Collateral and Margins': 25, 'FX': 11, 'Fixed Income': 7, 'Alternative': 1}
- `14:20:12`     Exchange: {'--': 619, 'NYSE': 588, 'NASDAQ': 354, 'Tokyo Stock Exchange': 179, 'Toronto Stock Exchange': 94, 'London Stock Exchange': 60, 'Asx - All Markets': 46, 'Nyse Euronext - Euronext Paris': 41, 'Xetra': 35}
- `14:20:12`     Currency: {'USD': 2232}
- `14:20:12`     Location: {'United States': 1380, 'Japan': 183, 'European Union': 114, 'Canada': 95, 'United Kingdom': 77, 'Australia': 53, 'France': 41, 'Germany': 39, 'Sweden': 29}
- `14:20:19` IVV: status 200, 509 lines; columns ['Ticker', 'Name', 'Type', 'Sector', 'Asset Class', 'Market Value', 'Notional Value', 'Quantity', 'Price', 'Location', 'Exchange', 'Currency', 'FX Rate', 'Accrual Date', 'Notional Weight', 'Market Weight']
- `14:20:19`     ["AAPL", "APPLE", "EQUITY", "Information Technology", "Equity", "70439442096.66", "70439442096.66", *** "358.54", "United States", "NASDAQ", "USD", "1", "--", "8.3", "8.31"]
- `14:20:19`     ["LIN", "LINDE PLC", "EQUITY", "Materials", "Equity", "3305185920.4", "3305185920.4", "6205640", "532.61", "United States", "NASDAQ", "USD", "1", "--", "0.39", "0.39"]
- `14:20:19`     ["ACN", "ACCENTURE PLC CLASS A", "EQUITY", "Information Technology", "Equity", "1992199080.16", "1992199080.16", "8237674", "241.84", "United States", "NYSE", "USD", "1", "--", "0.23", "0.23"]
- `14:20:19`     Asset Class: {'Equity': 505, 'Cash': 1, 'Money Market': 1, 'Cash Collateral and Margins': 1, 'Futures': 1}
- `14:20:19`     Exchange: {'NYSE': 343, 'NASDAQ': 160, '--': 3, 'Cboe BZX': 1, 'NO MARKET (E.G. UNLISTED)': 1, 'Index And Options Market': 1}
- `14:20:19`     Currency: {'USD': 509}
- `14:20:19`     Location: {'United States': 508, '--': 1}
# 5. What each tier covers

- `14:20:21` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `14:20:21` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$2.04tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `14:20:21` ✅ issuers' own figures cover $7.50tn in 1252 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

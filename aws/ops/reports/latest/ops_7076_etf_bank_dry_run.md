# 1. The run (in memory)

**Status:** success  
**Duration:** 188.4s  
**Finished:** 2026-11-30T14:51:42+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 544} | 185 |

## Log
- `14:51:38` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `14:51:38` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 0, "restated": 0, "requests": 1, "bytes_read": 871913, "errors": {}, "seconds": 0.3, "ledger_bytes": 0}
- `14:51:38` ✅ ssga: 188 funds read, newest day 2026-11-27 (188 funds on it), 1 requests, 0.9 MB, 0 s
- `14:51:38` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 0, "restated": 0, "requests": 191, "bytes_read": 473645, "errors": {}, "seconds": 3.0, "ledger_bytes": 0}
- `14:51:38` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 0.5 MB, 3 s
- `14:51:38` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-30", "funds_on_newest_day": 138, "rows_added": 0, "restated": 0, "requests": 198, "bytes_read": 683292, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 10.0, "ledger_bytes": 0}
- `14:51:38` ✅ direxion: 138 funds read, newest day 2026-11-30 (138 funds on it), 198 requests, 0.7 MB, 10 s
- `14:51:38` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 0, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `14:51:38` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `14:51:38` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 0, "restated": 0, "requests": 373, "bytes_read": 125951, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 28}, "seconds": 4.9, "ledger_bytes": 0}
- `14:51:38` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 373 requests, 0.1 MB, 5 s
- `14:51:38` ishares   {"status": "ok", "funds_in_ledger": 484, "funds_read_now": 544, "newest_day": "2026-11-27", "funds_on_newest_day": 544, "rows_added": 286942, "restated": 0, "requests": 61, "bytes_read": 338257632, "errors": {"not an ETF, left out": 44, "not an ETF, taken out of the ledger": 44, "workbooks read": 60}, "seconds": 179.9, "ledger_bytes": 0}
- `14:51:38` ✅ ishares: 544 funds read, newest day 2026-11-27 (544 funds on it), 61 requests, 338.3 MB, 180 s
- `14:51:38` samples: {"ishares_workbook": {"fund": "IVV", "as_of": "2026-11-27", "shares": 1158450000.0, "holdings": 509, "history_days": 6675, "first_rows": [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}, {"t": "NVDA", "n": "NVIDIA", "sector": "Information Technology", "cls": "Equity", "mv": 49025429483.92, "w": 5.78, "q": 325772008.0, "px": 150.49, "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}], "history_head": [["2026-11-27", 731.388835, 1158450000.0, 847277395905.75], ["2026-11-25", 719.874874, 1157650000.0, 833363147886.1], ["2026-11-24", 721.692815, 1157550000.0, 835395518003.25]]}}
- `14:51:38` holdings kept: {'direxion': 138, 'ishares': 58}; whole run 185 s, peak memory 719 MB
# 2. Issuers' shares against ETF Global's

- `14:51:39` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `14:51:39` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `14:51:39` ssga      fund-days compared 372: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `14:51:39` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `14:51:39` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `14:51:39` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:51:39` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `14:51:39` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `14:51:39` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `14:51:39` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `14:51:39` ishares   fund-days compared 6352: equal within 0.01% on 99.4%, within 0.5% on 99.4%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `14:51:39` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6352 fund-days
# 3. One fund each, side by side

- `14:51:39` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `14:51:39` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `14:51:39` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `14:51:39` SPY: ssga 2026-11-27 nav 728.14 shares 1,066,682,643 (2 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `14:51:39` SOXL: direxion 2026-11-30 nav 36.57 shares 422,600,060 (2 days, 2 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `14:51:39` 196 funds' holdings in memory: {'Direxion daily file': 138, 'iShares fund download': 58}
- `14:51:39` ✅ no holdings row carries an identifier column; 196 funds' holdings new in this run; fields kept: {'t': 533, 'n': 587, 'q': 587, 'px': 576, 'mv': 587, 'w': 587, 'sector': 171, 'cls': 173, 'loc': 171, 'exch': 171, 'ccy': 171, 'mat': 57, 'cpn': 57}
- `14:51:39` ✅ no kept ticker or name carries an identifier-shaped word (0 found)
- `14:51:40` where equity lines placed in the United States trade: {'NYSE': 9145, 'NASDAQ': 6826, 'Nyse Mkt Llc': 78, 'NO MARKET (E.G. UNLISTED)': 48, 'TXE': 36, 'Cboe BZX': 16, 'None': 7, 'Non-Nms Quotation Service (Nnqs)': 3}
- `14:51:40` where equity lines placed abroad trade: {'Tokyo Stock Exchange': 3368, 'National Stock Exchange Of India': 1766, 'Hong Kong Exchanges And Clearing Ltd': 1539, 'Shanghai Stock Exchange': 1250, 'London Stock Exchange': 1000, 'Shenzhen Stock Exchange': 895, 'Taiwan Stock Exchange': 874, 'Korea Exchange (Stock Market)': 825, 'Asx - All Markets': 751, 'Toronto Stock Exchange': 722, 'Xetra': 600, 'Nasdaq Omx Nordic': 565, 'Nyse Euronext - Euronext Paris': 548, 'SIX Swiss Exchange': 473}
- `14:51:40` iShares workbooks whose holdings sheet has no exchange column (a trust holding one thing): ['IBIT']
- `14:51:40` ✅ 58 iShares workbooks are kept again, 57 with the exchange each line trades on (a file on record without it is kept anew, the same day too)
# 4b. Workbooks asked for and not read

- `14:51:40` not read: 0 funds, by reason {}
- `14:51:40` which: 
- `14:51:40` the next run would begin with: MTUM IWS TLH TIP IWY IWO IWN EFG EMB IQLT SUB IAGG SCZ IGV FLOT IBB ITA ESGD IGF PFF BAI THRO IEUR IJK URTH
- `14:51:40` ✅ workbooks read in this run: 60 of 60 asked
- `14:51:40` ✅ none of the 0 funds not read is among the next run's first 40: a refusal waits its lap
- `14:51:40` ✅ the iShares ledger holds no mutual fund's share class (0 found); the catalogue named 44, 44 taken out of the ledger
- `14:51:40` IAU: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:51:40` SLV: 420 days on file, 420 exact; newest ['2026-11-27']
- `14:51:40` IAUM: 1 days on file, 0 exact; newest ['2026-11-27']
- `14:51:40` ✅ the metal trusts' history of shares is read from a workbook without a holdings sheet
- `14:51:40` manifest: workbooks_seen 60, workbooks_not_read 0
- `14:51:40` IVV (iShares fund download) as of 2026-11-27, shares 1158450000.0, 509 rows; first [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}]
- `14:51:40` SOXL (Direxion daily file) as of 2026-11-30, shares 422600060.0, 44 rows; first [{"t": "AMD", "n": "ADVANCED MICRO DEVICES", "q": 2014532.0, "px": 424.54, "mv": 855249415.28, "w": 5.5227335486}, {"t": "ADI", "n": "ANALOG DEVICES INC", "q": 1309617.0, "px": 346.0, "mv": 453127482.0, "w": 2.9260497604}]
- `14:51:40` TLT (iShares fund download) as of 2026-11-27, shares 603600000.0, 49 rows; first [{"n": "TREASURY BOND", "sector": "Treasuries", "cls": "Fixed Income", "mv": 1977107893.65, "w": 4.03862, "q": 2206338400.0, "px": 89.46, "loc": "United States", "exch": null, "ccy": "USD", "mat": "2054-05-15", "cpn": 4.63}, {"n": "TREASURY BOND", "sector": "Treasuries", "cls": "Fixed Income", "mv": 1957167479.77, "w": 3.99789, "q": 2139408800.0, "px": 91.32, "loc": "United States", "exch": null, "ccy": "USD", "mat": "2055-05-15", "cpn": 4.75}]
# 4c. What the catalogue calls each fund, and the funds whose workbook has other sheets

- `14:51:40` catalogue: status 200, 528 entries, 44 with a mutual fund's ticker (five letters ending in X); refused workbooks among them: 0 of 0
- `14:51:40` fields: aladdinAssetClass aladdinAssetClassCode aladdinCountry aladdinCountryCode aladdinEsgClassification aladdinEsgClassificationCode aladdinMarketType aladdinMarketTypeCode aladdinRegion aladdinRegionCode aladdinSubAssetClass aladdinSubAssetClassCode bidPrice cleanDuration dailyPerformanceYearToDate effectiveDuration esg.alternatives esg.suiteCategory esg.suiteCategoryCode fees fundName fxHedgedYield glsDoc inceptionDate investmentStyle investmentStyleCode investorClassName localExchangeTicker mgt modelOad modelOad_effectiveDuration navAmount navAmountAsOf navAnnualisedAsOf navFiveYearAnnualized navOneYearAnnualized navPerfAsOf navSinceInceptionAnnualized navTenYearAnnualized navThreeYearAnnualized navYearToDate netr oneWeekSecYield oneWeekUnsubsidizedSecYield optionAdjustedSpread optionAdjustedSpreadAsOf portfolioId priceFiveYearAnnualized priceOneYearAnnualized priceSinceInceptionAnnualized priceTenYearAnnualized priceThreeYearAnnualized priceYearAsOf priceYearToDate productPageUrl productRange productRangeCode productType productView quarterlyNavAsOf quarterlyNavFiveYearAnnualized quarterlyNavOneYearAnnualized quarterlyNavSinceInceptionAnnualized quarterlyNavTenYearAnnualized quarterlyNavThreeYearAnnualized quarterlyNavYearToDate quarterlyPriceAsOf quarterlyPriceFiveYearAnnualized quarterlyPriceOneYearAnnualized quarterlyPriceSinceInceptionAnnualized quarterlyPriceTenYearAnnualized quarterlyPriceThreeYearAnnualized quarterlyPriceYearToDate ter ter_ocf thirtyDaySecYield thirtyDaySecYieldAsOf totalNetAssets totalNetAssetsFund totalNetAssetsFundAsOf twelveMonTrlYield twelveMonTrlYieldAsOf unsubsidizedYield weightedAvgYieldToMaturity yieldToWorst yieldToWorstAsOf
- `14:51:40`   aladdinAssetClass: IVV "Equity" | BAIPX "Fixed Income"
- `14:51:40`     all entries (fund-like ticker, value): {(False, '"Equity"'): 292, (False, '"Fixed Income"'): 153, (True, '"Equity"'): 30, (False, '"Multi Asset"'): 18, (True, '"Fixed Income"'): 11, (False, '"Real Estate"'): 8, (False, '"Commodity"'): 7, (False, '"Digital Assets"'): 4, (True, '"Real Estate"'): 3, (False, '"Cash"'): 2}
- `14:51:40`   aladdinAssetClassCode: IVV "43511" | BAIPX "43515"
- `14:51:40`     all entries (fund-like ticker, value): {(False, '"43511"'): 292, (False, '"43515"'): 153, (True, '"43511"'): 30, (False, '"43521"'): 18, (True, '"43515"'): 11, (False, '"43530"'): 8, (False, '"43525"'): 7, (False, '"62183"'): 4, (True, '"43530"'): 3, (False, '"43518"'): 2}
- `14:51:40`   aladdinSubAssetClass: IVV "Large Cap" | BAIPX "Inflation"
- `14:51:40`   aladdinSubAssetClassCode: IVV "43580" | BAIPX "43573"
- `14:51:40`   investorClassName: IVV " " | BAIPX "Investor A"
- `14:51:40`     all entries (fund-like ticker, value): {(False, '" "'): 475, (True, '"Institutional"'): 12, (True, '"Class K"'): 12, (True, '"Investor A"'): 12, (False, '"US Class"'): 6, (True, '"Investor P"'): 5, (True, '"Class G"'): 2, (False, '"USD"'): 2, (False, '"New York (NYSE) (Arc"'): 1, (True, '"Service"'): 1}
- `14:51:40`   localExchangeTicker: IVV "IVV" | BAIPX "BAIPX"
- `14:51:40`   productPageUrl: IVV "/us/products/239726/ishares-core-s-p-500-etf" | BAIPX "/us/products/282302/ishares-short-term-tips-bond-index-fund"
- `14:51:40`   productRange: IVV [["Core", "Equity"], ["US Equity Size & Style", "S&P"]] | BAIPX null
- `14:51:40`   productRangeCode: IVV [["2", "3"], ["59", "60"]] | BAIPX null
- `14:51:40`   productType: IVV "ISHARES_FUND_DATA" | BAIPX "BLK_MUTUAL_FUND_DATA"
- `14:51:40`     all entries (fund-like ticker, value): {(False, '"ISHARES_FUND_DATA"'): 484, (True, '"BLK_MUTUAL_FUND_DATA"'): 44}
- `14:51:40`   productView: IVV ["etf"] | BAIPX ["mutualFund"]
- `14:51:40`     all entries (fund-like ticker, value): {(False, '["etf"]'): 484, (True, '["mutualFund"]'): 44}
- `14:51:40` published universe: 5962 funds, columns ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee', 'note']
- `14:51:40` published universe: 0 of them carry a mutual fund's ticker; assets $0.0bn; sources {}; first []
- `14:51:40` published universe: funds from their issuers $4.48tn; without those tickers $4.48tn
# 5. What each tier covers

- `14:51:42` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `14:51:42` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$2.04tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `14:51:42` ✅ issuers' own figures cover $7.50tn in 1252 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

# 1. The run (in memory)

**Status:** success  
**Duration:** 95.7s  
**Finished:** 2026-11-30T13:00:33+00:00  

## Data

| failed_checks | funds | seconds |
|---|---|---|
| 0 | {'ssga': 188, 'proshares': 191, 'direxion': 138, 'fmp': 7299, 'invesco': 251, 'ishares': 548} | 88 |

## Log
- `13:00:26` universe: {"us_listed_funds": 7450, "as_of": "2026-11-29", "by_issuer": {"other": 2373, "iShares": 601, "First Trust": 370, "Invesco": 361, "State Street": 217, "Corgi": 210, "Direxion": 198, "Innovator": 194, "ProShares": 191, "Global X": 177, "WisdomTree": 134, "Vanguard": 117, "VanEck": 112, "GraniteShares": 103, "JPMorgan": 97, "Fidelity": 95, "iPath": 83, "Pacer": 82, "Franklin Templeton": 81, "Leverage Shares": 78, "PGIM": 75, "Themes": 71, "YieldMax": 69, "Roundhill": 67, "Goldman Sachs": 63, "DWS": 63, "Northern Trust": 61, "Amplify": 60, "Simplify": 58, "Defiance": 57}}
- `13:00:26` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 0, "restated": 0, "requests": 1, "bytes_read": 871913, "errors": {}, "seconds": 0.2, "ledger_bytes": 0}
- `13:00:26` ✅ ssga: 188 funds read, newest day 2026-11-27 (188 funds on it), 1 requests, 0.9 MB, 0 s
- `13:00:26` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 0, "restated": 0, "requests": 191, "bytes_read": 473645, "errors": {}, "seconds": 2.8, "ledger_bytes": 0}
- `13:00:26` ✅ proshares: 191 funds read, newest day 2026-11-27 (164 funds on it), 191 requests, 0.5 MB, 3 s
- `13:00:26` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-30", "funds_on_newest_day": 138, "rows_added": 0, "restated": 0, "requests": 198, "bytes_read": 683292, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 7.9, "ledger_bytes": 0}
- `13:00:26` ✅ direxion: 138 funds read, newest day 2026-11-30 (138 funds on it), 198 requests, 0.7 MB, 8 s
- `13:00:26` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 0, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.0, "ledger_bytes": 0}
- `13:00:26` ✅ fmp: 7299 funds read, newest day 2026-11-29 (7299 funds on it), 0 requests, 0.0 MB, 0 s
- `13:00:26` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 0, "restated": 0, "requests": 373, "bytes_read": 125919, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 28}, "seconds": 3.2, "ledger_bytes": 0}
- `13:00:26` ✅ invesco: 251 funds read, newest day 2026-11-27 (251 funds on it), 373 requests, 0.1 MB, 3 s
- `13:00:26` ishares   {"status": "ok", "funds_in_ledger": 528, "funds_read_now": 548, "newest_day": "2026-11-27", "funds_on_newest_day": 548, "rows_added": 62419, "restated": 0, "requests": 61, "bytes_read": 141956939, "errors": {"workbook status 400": 37, "iShares workbook sheets": 3, "workbooks read": 20}, "seconds": 83.3, "ledger_bytes": 0}
- `13:00:26` ✅ ishares: 548 funds read, newest day 2026-11-27 (548 funds on it), 61 requests, 142.0 MB, 83 s
- `13:00:26` samples: {"ishares_workbook": {"fund": "AOK", "as_of": "2026-11-27", "shares": 21550000.0, "holdings": 34953, "history_days": 4544, "first_rows": [{"t": "TMCXX", "n": "BLK Liquidity Temp Cash Inst #21", "sector": "Cash and/or Derivatives", "cls": "Money Market", "mv": 23410443.07, "w": 2.7011675046818224, "q": 23410443.0, "px": 1.0, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 4.07}, {"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 11916397.97, "w": 1.374949926115193, "q": 33236.0, "px": 358.54, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 0.0}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 8334325.59, "w": 0.9616396148433152, "q": 16910.0, "px": 492.85, "loc": "United States", "ccy": "USD", "mat": null, "cpn": 0.0}], "history_head": [["2026-11-27", 40.124016, 21550000.0, 864672544.8], ["2026-11-25", 40.000201, 21350000.0, 854004291.35], ["2026-11-24", 39.916758, 21150000.0, 844239431.7]]}}
- `13:00:26` holdings kept: {'ishares': 20}; whole run 88 s, peak memory 907 MB
# 2. Issuers' shares against ETF Global's

- `13:00:27` ETF Global rows on file: 229331 (2026-10.json.gz, 2026-11.json.gz)
- `13:00:27` Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).
- `13:00:27` ssga      fund-days compared 371: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `13:00:27` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `13:00:27` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `13:00:27` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `13:00:27` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
- `13:00:27` fmp       fund-days compared 0: equal within 0.01% on 0.0%, within 0.5% on 0.0%, a split apart on 0; furthest []
- `13:00:27` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `13:00:27` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `13:00:27` ishares   fund-days compared 6764: equal within 0.01% on 99.4%, within 0.5% on 99.5%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `13:00:27` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6764 fund-days
# 3. One fund each, side by side

- `13:00:27` IVV: fmp 2026-11-29 nav 731.9 shares 1,158,448,154 (1 days, 0 exact); ishares 2026-11-27 nav 731.388835 shares 1,158,450,000 (420 days, 420 exact) | ETF Global 2026-11-27 shares 1,159,250,000
- `13:00:27` TQQQ: proshares 2026-11-27 nav 48.7521 shares 609,650,000 (420 days, 420 exact); fmp 2026-11-29 nav 48.85 shares 612,226,123 (1 days, 0 exact) | ETF Global 2026-11-25 shares 600,200,000
- `13:00:27` QQQ: fmp 2026-11-29 nav 650.99 shares 701,649,140 (1 days, 0 exact); invesco 2026-11-27 nav 650.449204 shares 701,650,000 (1 days, 1 exact) | ETF Global 2026-11-27 shares 701,650,000
- `13:00:27` SPY: ssga 2026-11-27 nav 728.14 shares 1,066,682,643 (2 days, 0 exact); fmp 2026-11-29 nav 728.32 shares 1,064,574,737 (1 days, 0 exact) | ETF Global 2026-11-27 shares 1,069,232,116
- `13:00:27` SOXL: direxion 2026-11-30 nav 36.57 shares 422,600,060 (2 days, 2 exact); fmp 2026-11-29 nav 36.57 shares 317,600,059 (1 days, 0 exact) | ETF Global 2026-11-27 shares 412,200,060
# 4. Holdings kept

- `13:00:27` 20 funds' holdings in memory: {'iShares fund download': 20}
- `13:00:27` ✅ no holdings row carries an identifier column; 20 funds' holdings new in this run; fields kept: {'t': 39, 'n': 60, 'sector': 60, 'cls': 60, 'mv': 60, 'w': 60, 'q': 60, 'px': 51, 'loc': 60, 'ccy': 60, 'mat': 30, 'cpn': 27}
- `13:00:27` ✅ no kept ticker or name carries an identifier-shaped word (0 found)
# 4b. Workbooks asked for and not read

- `13:00:27` not read: 40 funds, by reason {'workbook status 400': 37, 'iShares workbook sheets': 3}
- `13:00:27` which: BAIPX BASMX BDBKX BDBPX BDOAX BDOIX BDOKX BIIPX BITSX BKIPX BKTSX BMOAX BMOIX BMOPX BRGAX BRGKX BRGNX BRMAX BRMIX BRMKX BSMAX BSMIX BSMKX BSPAX BSPGX BSPIX BSPPX BSPSX BTMGX BTMKX BTMPX IAU IAUM MAIIX MASKX MDIIX MDSKX SLV WFBIX WFSPX
- `13:00:27` the next run would begin with: EWN ECH ISCV IBMP TOPT CMDY WSML ISCF HYGH IAT IXG IAK IBTM HEWJ INDY ETHB IBHF ILTB INRO IETC IBMR IBHG KSA IBHI EMHY
- `13:00:27` ✅ workbooks read in this run: 20 of 60 asked
- `13:00:27` ✅ none of the 40 funds not read is among the next run's first 40: a refusal waits its lap
- `13:00:27` manifest: workbooks_seen 263, workbooks_not_read 40
# 4c. What the catalogue calls each fund, and the funds whose workbook has other sheets

- `13:00:27` catalogue: status 200, 528 entries, 44 with a mutual fund's ticker (five letters ending in X); refused workbooks among them: 37 of 37
- `13:00:27` fields: aladdinAssetClass aladdinAssetClassCode aladdinCountry aladdinCountryCode aladdinEsgClassification aladdinEsgClassificationCode aladdinMarketType aladdinMarketTypeCode aladdinRegion aladdinRegionCode aladdinSubAssetClass aladdinSubAssetClassCode bidPrice cleanDuration dailyPerformanceYearToDate effectiveDuration esg.alternatives esg.suiteCategory esg.suiteCategoryCode fees fundName fxHedgedYield glsDoc inceptionDate investmentStyle investmentStyleCode investorClassName localExchangeTicker mgt modelOad modelOad_effectiveDuration navAmount navAmountAsOf navAnnualisedAsOf navFiveYearAnnualized navOneYearAnnualized navPerfAsOf navSinceInceptionAnnualized navTenYearAnnualized navThreeYearAnnualized navYearToDate netr oneWeekSecYield oneWeekUnsubsidizedSecYield optionAdjustedSpread optionAdjustedSpreadAsOf portfolioId priceFiveYearAnnualized priceOneYearAnnualized priceSinceInceptionAnnualized priceTenYearAnnualized priceThreeYearAnnualized priceYearAsOf priceYearToDate productPageUrl productRange productRangeCode productType productView quarterlyNavAsOf quarterlyNavFiveYearAnnualized quarterlyNavOneYearAnnualized quarterlyNavSinceInceptionAnnualized quarterlyNavTenYearAnnualized quarterlyNavThreeYearAnnualized quarterlyNavYearToDate quarterlyPriceAsOf quarterlyPriceFiveYearAnnualized quarterlyPriceOneYearAnnualized quarterlyPriceSinceInceptionAnnualized quarterlyPriceTenYearAnnualized quarterlyPriceThreeYearAnnualized quarterlyPriceYearToDate ter ter_ocf thirtyDaySecYield thirtyDaySecYieldAsOf totalNetAssets totalNetAssetsFund totalNetAssetsFundAsOf twelveMonTrlYield twelveMonTrlYieldAsOf unsubsidizedYield weightedAvgYieldToMaturity yieldToWorst yieldToWorstAsOf
- `13:00:27`   aladdinAssetClass: IVV "Equity" | BAIPX "Fixed Income"
- `13:00:27`     all entries (fund-like ticker, value): {(False, '"Equity"'): 292, (False, '"Fixed Income"'): 153, (True, '"Equity"'): 30, (False, '"Multi Asset"'): 18, (True, '"Fixed Income"'): 11, (False, '"Real Estate"'): 8, (False, '"Commodity"'): 7, (False, '"Digital Assets"'): 4, (True, '"Real Estate"'): 3, (False, '"Cash"'): 2}
- `13:00:27`   aladdinAssetClassCode: IVV "43511" | BAIPX "43515"
- `13:00:27`     all entries (fund-like ticker, value): {(False, '"43511"'): 292, (False, '"43515"'): 153, (True, '"43511"'): 30, (False, '"43521"'): 18, (True, '"43515"'): 11, (False, '"43530"'): 8, (False, '"43525"'): 7, (False, '"62183"'): 4, (True, '"43530"'): 3, (False, '"43518"'): 2}
- `13:00:27`   aladdinSubAssetClass: IVV "Large Cap" | BAIPX "Inflation"
- `13:00:27`   aladdinSubAssetClassCode: IVV "43580" | BAIPX "43573"
- `13:00:27`   investorClassName: IVV " " | BAIPX "Investor A"
- `13:00:27`     all entries (fund-like ticker, value): {(False, '" "'): 475, (True, '"Institutional"'): 12, (True, '"Class K"'): 12, (True, '"Investor A"'): 12, (False, '"US Class"'): 6, (True, '"Investor P"'): 5, (True, '"Class G"'): 2, (False, '"USD"'): 2, (False, '"New York (NYSE) (Arc"'): 1, (True, '"Service"'): 1}
- `13:00:27`   localExchangeTicker: IVV "IVV" | BAIPX "BAIPX"
- `13:00:27`   productPageUrl: IVV "/us/products/239726/ishares-core-s-p-500-etf" | BAIPX "/us/products/282302/ishares-short-term-tips-bond-index-fund"
- `13:00:27`   productRange: IVV [["Core", "Equity"], ["US Equity Size & Style", "S&P"]] | BAIPX null
- `13:00:27`   productRangeCode: IVV [["2", "3"], ["59", "60"]] | BAIPX null
- `13:00:27`   productType: IVV "ISHARES_FUND_DATA" | BAIPX "BLK_MUTUAL_FUND_DATA"
- `13:00:27`     all entries (fund-like ticker, value): {(False, '"ISHARES_FUND_DATA"'): 484, (True, '"BLK_MUTUAL_FUND_DATA"'): 44}
- `13:00:27`   productView: IVV ["etf"] | BAIPX ["mutualFund"]
- `13:00:27`     all entries (fund-like ticker, value): {(False, '["etf"]'): 484, (True, '["mutualFund"]'): 44}
- `13:00:27` published universe: 7392 funds, columns ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee', 'note']
- `13:00:27` published universe: 44 of them carry a mutual fund's ticker; assets $484.3bn; sources {'issuer': 44}; first [('BSPAX', 'iShares', 58.0, None, None, True), ('BSPGX', 'iShares', 58.0, None, None, True), ('BSPIX', 'iShares', 58.0, None, None, True), ('BSPPX', 'Other', 58.0, None, None, True), ('BSPSX', 'Other', 58.0, None, None, True), ('WFSPX', 'iShares', 58.0, None, None, True), ('BTMGX', 'Other', 12.8, None, None, True), ('BTMKX', 'iShares', 12.8, None, None, True), ('BTMPX', 'Other', 12.8, None, None, True), ('MAIIX', 'Other', 12.8, None, None, True)]
- `13:00:27` published universe: funds from their issuers $5.11tn; without those tickers $4.62tn
- `13:00:28` IAU: status 200, 2.0 MB, sheets {'Disclaimers': 14, 'Historical': 5499, 'Performance': 265}
- `13:00:28`     Disclaimers | ["The content contained herein is owned or licensed by BlackRock and/or its third-party in
- `13:00:28`     Disclaimers | ["THE PERFORMANCE QUOTED REPRESENTS PAST PERFORMANCE AND DOES NOT GUARANTEE FUTURE RESULTS
- `13:00:28`     Disclaimers | ["For standardized performance, click here."]
- `13:00:28`     Disclaimers | ["Holdings subject to change. Past distributions not indicative of future distributions."]
- `13:00:28`     Disclaimers | ["The published NAV uses systematic fair value to price certain foreign assets after the c
- `13:00:28`     Disclaimers | ["The values for \u201cprice\u201d shown herein generally represent a price provided by a
- `13:00:28`     Disclaimers | ["THIS INFORMATION MUST BE PRECEEDED OR ACCOMPANIED BY A PROSPECTUS. INVESTORS SHOULD READ
- `13:00:28`     Disclaimers | ["For a current prospectus, click here."]
- `13:00:28`     Disclaimers | ["This information should not be relied upon as research, investment advice, or a recommen
- `13:00:28`     Historical | ["As Of", "NAV per Share", "Ex-Dividends", "Shares Outstanding"]
- `13:00:28`     Historical | ["Nov 27, 2026", "68.285213", "--", ***
- `13:00:28`     Historical | ["Nov 25, 2026", "65.126272", "--", ***
- `13:00:28`     Historical | ["Nov 24, 2026", "68.079863", "--", ***
- `13:00:28`     Historical | ["Nov 23, 2026", "68.908111", "--", ***
- `13:00:28`     Historical | ["Nov 20, 2026", "67.072597", "--", ***
- `13:00:28`     Historical | ["Nov 19, 2026", "69.698281", "--", ***
- `13:00:28`     Historical | ["Nov 18, 2026", "70.635534", "--", ***
- `13:00:28`     Historical | ["Nov 17, 2026", "72.491715", "--", ***
- `13:00:28`     Performance | ["iShares Gold Trust"]
- `13:00:28`     Performance | ["Fund Inception", "01/21/2005"]
- `13:00:28`     Performance | ["Month End Date", "Monthly Total (NAV) Return"]
- `13:00:28`     Performance | ["Jan 31, 2005", "--"]
- `13:00:28`     Performance | ["Feb 28, 2005", "3.45"]
- `13:00:28`     Performance | ["Mar 31, 2005", "-1.82"]
- `13:00:28`     Performance | ["Apr 30, 2005", "1.44"]
- `13:00:28`     Performance | ["May 31, 2005", "-4.33"]
- `13:00:28`     Performance | ["Jun 30, 2005", "4.67"]
- `13:00:30` SLV: status 200, 1.9 MB, sheets {'Disclaimers': 14, 'Historical': 5188, 'Performance': 266}
- `13:00:30`     Disclaimers | ["The content contained herein is owned or licensed by BlackRock and/or its third-party in
- `13:00:30`     Disclaimers | ["THE PERFORMANCE QUOTED REPRESENTS PAST PERFORMANCE AND DOES NOT GUARANTEE FUTURE RESULTS
- `13:00:30`     Disclaimers | ["For standardized performance, click here."]
- `13:00:30`     Disclaimers | ["Holdings subject to change. Past distributions not indicative of future distributions."]
- `13:00:30`     Disclaimers | ["The published NAV uses systematic fair value to price certain foreign assets after the c
- `13:00:30`     Disclaimers | ["The values for \u201cprice\u201d shown herein generally represent a price provided by a
- `13:00:30`     Disclaimers | ["THIS INFORMATION MUST BE PRECEEDED OR ACCOMPANIED BY A PROSPECTUS. INVESTORS SHOULD READ
- `13:00:30`     Disclaimers | ["For a current prospectus, click here."]
- `13:00:30`     Disclaimers | ["This information should not be relied upon as research, investment advice, or a recommen
- `13:00:30`     Historical | ["As Of", "NAV per Share", "Ex-Dividends", "Shares Outstanding"]
- `13:00:30`     Historical | ["Nov 27, 2026", "39.736957", "--", ***
- `13:00:30`     Historical | ["Nov 25, 2026", "35.549604", "--", ***
- `13:00:30`     Historical | ["Nov 24, 2026", "38.321286", "--", ***
- `13:00:30`     Historical | ["Nov 23, 2026", "38.362433", "--", ***
- `13:00:30`     Historical | ["Nov 20, 2026", "38.228598", "--", ***
- `13:00:30`     Historical | ["Nov 19, 2026", "40.625707", "--", ***
- `13:00:30`     Historical | ["Nov 18, 2026", "41.258131", "--", ***
- `13:00:30`     Historical | ["Nov 17, 2026", "43.045986", "--", ***
- `13:00:30`     Performance | ["iShares Silver Trust"]
- `13:00:30`     Performance | ["Fund Inception", "04/21/2006"]
- `13:00:30`     Performance | ["Month End Date", "Monthly Total (NAV) Return"]
- `13:00:30`     Performance | ["Jan 31, 2005", "--"]
- `13:00:30`     Performance | ["Feb 28, 2005", "--"]
- `13:00:30`     Performance | ["Mar 31, 2005", "--"]
- `13:00:30`     Performance | ["Apr 30, 2005", "--"]
- `13:00:30`     Performance | ["May 31, 2005", "--"]
- `13:00:30`     Performance | ["Jun 30, 2005", "--"]
- `13:00:31` IAUM: status 200, 0.5 MB, sheets {'Disclaimers': 14, 'Historical': 1374, 'Performance': 68}
- `13:00:31`     Disclaimers | ["The content contained herein is owned or licensed by BlackRock and/or its third-party in
- `13:00:31`     Disclaimers | ["THE PERFORMANCE QUOTED REPRESENTS PAST PERFORMANCE AND DOES NOT GUARANTEE FUTURE RESULTS
- `13:00:31`     Disclaimers | ["For standardized performance, click here."]
- `13:00:31`     Disclaimers | ["Holdings subject to change. Past distributions not indicative of future distributions."]
- `13:00:31`     Disclaimers | ["The published NAV uses systematic fair value to price certain foreign assets after the c
- `13:00:31`     Disclaimers | ["The values for \u201cprice\u201d shown herein generally represent a price provided by a
- `13:00:31`     Disclaimers | ["THIS INFORMATION MUST BE PRECEEDED OR ACCOMPANIED BY A PROSPECTUS. INVESTORS SHOULD READ
- `13:00:31`     Disclaimers | ["For a current prospectus, click here."]
- `13:00:31`     Disclaimers | ["This information should not be relied upon as research, investment advice, or a recommen
- `13:00:31`     Historical | ["As Of", "NAV per Share", "Ex-Dividends", "Shares Outstanding"]
- `13:00:31`     Historical | ["Nov 27, 2026", "36.206297", "--", ***
- `13:00:31`     Historical | ["Nov 25, 2026", "34.531256", "--", ***
- `13:00:31`     Historical | ["Nov 24, 2026", "36.096915", "--", ***
- `13:00:31`     Historical | ["Nov 23, 2026", "36.535828", "--", ***
- `13:00:31`     Historical | ["Nov 20, 2026", "35.56221", "--", ***
- `13:00:31`     Historical | ["Nov 19, 2026", "36.954026", "--", ***
- `13:00:31`     Historical | ["Nov 18, 2026", "37.450723", "--", ***
- `13:00:31`     Historical | ["Nov 17, 2026", "38.434582", "--", ***
- `13:00:31`     Performance | ["iShares Gold Trust Micro"]
- `13:00:31`     Performance | ["Fund Inception", "06/15/2021"]
- `13:00:31`     Performance | ["Month End Date", "Monthly Total (NAV) Return"]
- `13:00:31`     Performance | ["Jun 30, 2021", "--"]
- `13:00:31`     Performance | ["Jul 31, 2021", "3.57"]
- `13:00:31`     Performance | ["Aug 31, 2021", "-0.6"]
- `13:00:31`     Performance | ["Sep 30, 2021", "-4.02"]
- `13:00:31`     Performance | ["Oct 31, 2021", "1.55"]
- `13:00:31`     Performance | ["Nov 30, 2021", "1.98"]
# 5. What each tier covers

- `13:00:33` US-listed funds by FMP's market value: $22.27tn in 7299 funds
- `13:00:33` issuers' own daily figures: {'ishares': '$4.42tn', 'ssga': '$1.89tn', 'invesco': '$0.91tn', 'proshares': '$0.09tn', 'direxion': '$0.05tn'}
- `13:00:33` ✅ issuers' own figures cover $7.36tn in 1296 funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (7299 funds)

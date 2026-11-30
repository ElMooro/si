# 7068 - the stand-ins for Massive, measured against Massive's own figures, 2026-11-30T00:50+00:00

**Status:** success  
**Duration:** 32.9s  
**Finished:** 2026-11-30T00:50:43+00:00  

## Data

| failed_checks | fmp_mb | sessions_compared |
|---|---|---|
| 0 | 6.0 | 3 |

## Log
- `00:50:10` keys read (never printed): FMP yes, Massive yes, EODHD yes, Alpha Vantage yes
## 1. FMP's whole-market end-of-day file against Massive's

- `00:50:12` 2026-11-24: FMP's file HTTP 200, 4.0 MB on the wire, 1.2 s, 69244 symbols (columns ['symbol', 'date', 'open', 'low', 'high', 'close', 'adjClose', 'volume']; dates in it {'2026-11-24': 69244})
- `00:50:12`    Massive has 12630 tickers; FMP has 12446 of them = 98.5% of the names and 99.92% of the day's dollars traded
- `00:50:12`    close equal within 0.01% on 87.92% of them, within 0.1% on 98.83%, within 1% on 99.89%; open, high, low and close all within 0.2% on 98.04%
- `00:50:12`    volume, FMP over Massive: median 1.000; a tenth of the names under 1.000, a tenth over 1.004; equal within 2% on 93.8%
- `00:50:12`    furthest apart on the close: [('GMEX', 0.1347, 2.56), ('INLF', 0.1919, 3.07), ('FNUC', 0.306, 4.59), ('SGLY', 0.3502, 3.5), ('HUDI', 0.4984, 3.99), ('PFSA', 0.2775, 2.22), ('PASG', 3.715, 22.29), ('YAAS', 0.6908, 4.14)]
- `00:50:12`    in Massive's and not in FMP's: 184 tickers; the most traded: ['ET', 'HPE-PC', 'DDS', 'BA-PA', 'CECO', 'ORCL-PD', 'TXCP', 'ANTZ', 'ANUU', 'ANTT', 'ALB-PA', 'ANSS', 'SUNC', 'SUN', 'IBOC', 'OBK']
- `00:50:12`    SPY    Massive o h l c v vw n [715.148, 720.93, 712.14, 718.78, 64740484.868913, 717.0507, 953269] | FMP o h l c v adj [715.15, 720.93, 712.14, 718.78, 64343213.0, 718.78]
- `00:50:12`    AAPL   Massive o h l c v vw n [348.06, 354.4, 345.88, 354.07, 41262687.86797, 352.628, 746435] | FMP o h l c v adj [348.06, 354.4, 345.88, 354.07, 41270446.0, 354.07]
- `00:50:12`    BRK-B  Massive o h l c v vw n [574, 579.79, 571.34, 577.21, 4044506.362441, 577.2597, 110537] | FMP o h l c v adj [574.0, 579.79, 571.34, 577.21, 4044504.0, 577.21]
- `00:50:12`    IWM    Massive o h l c v vw n [264.02, 268.31, 263.97, 267.14, 30272292.668662, 266.5792, 262385] | FMP o h l c v adj [264.02, 268.31, 263.97, 267.14, 30121300.0, 267.14]
- `00:50:13` 2026-11-25: FMP's file HTTP 429 in 0.3 s - {
  "Error Message": "Limit Reach. This is a bulk endpoint that provides a significant amount of data that is updated on
- `00:50:13` 2026-11-27: FMP's file HTTP 429 in 0.3 s - {
  "Error Message": "Limit Reach. This is a bulk endpoint that provides a significant amount of data that is updated on
## 2. FMP's whole-exchange quotes and intraday bars

- `00:50:14` NASDAQ  HTTP 200, 1.18 MB on the wire, 0.7 s, 14701 rows; a row holds ['change', 'changePercentage', 'dayHigh', 'dayLow', 'exchange', 'marketCap', 'name', 'open', 'previousClose', 'price', 'priceAvg200', 'priceAvg50', 'symbol', 'timestamp', 'volume', 'yearHigh', 'yearLow']; stamps 1999-04-20T04:00+00:00 to 2026-11-29T21:00+00:00
- `00:50:14` NYSE    HTTP 200, 0.38 MB on the wire, 0.3 s, 4670 rows; a row holds ['change', 'changePercentage', 'dayHigh', 'dayLow', 'exchange', 'marketCap', 'name', 'open', 'previousClose', 'price', 'priceAvg200', 'priceAvg50', 'symbol', 'timestamp', 'volume', 'yearHigh', 'yearLow']; stamps 2004-02-02T05:00+00:00 to 2026-11-27T18:03+00:00
- `00:50:15` AMEX    HTTP 200, 0.38 MB on the wire, 0.3 s, 4239 rows; a row holds ['change', 'changePercentage', 'dayHigh', 'dayLow', 'exchange', 'marketCap', 'name', 'open', 'previousClose', 'price', 'priceAvg200', 'priceAvg50', 'symbol', 'timestamp', 'volume', 'yearHigh', 'yearLow']; stamps 2014-10-01T04:00+00:00 to 2026-11-27T18:00+00:00
- `00:50:15` the three files together: 23610 symbols; 10663 of Massive's 12450 tickers (85.6%); price equal to Massive's close of 2026-11-27 within 0.1% on 90.8%; 10585 carry open, high, low, price and volume
- `00:50:15`    SPY: {'price': 728.32, 'open': 725.86, 'dayHigh': 729.15, 'dayLow': 719.62, 'volume': 40442229, 'previousClose': 716.7, 'timestamp': 1795802400, 'exchange': 'AMEX'}
- `00:50:15`    AAPL: {'price': 358.54, 'open': 358.44, 'dayHigh': 359.5, 'dayLow': 355.64, 'volume': 22683910, 'previousClose': 355.58, 'timestamp': 1795802401, 'exchange': 'NASDAQ'}
- `00:50:15` batch quote, a few names           HTTP 200, 3 rows, 0.00 MB, 0.1 s; earliest row {'symbol': 'IWM', 'name': 'iShares Russell 2000 ETF', 'price': 273.79, 'changePercentage': 1.82988, 'change': 4.92, 'volume': 16120979, 'dayLow': 270.
- `00:50:15` 5-minute bars, one name            HTTP 200, 42 rows, 0.00 MB, 0.2 s; earliest row {'date': '2026-11-27 09:30:00', 'open': 725.86, 'low': 722.8, 'high': 726.01, 'close': 723.15, 'volume': 2632299}
- `00:50:15` 1-minute bars, one name            HTTP 200, 210 rows, 0.00 MB, 0.1 s; earliest row {'date': '2026-11-27 09:30:00', 'open': 725.86, 'low': 724.73, 'high': 726.01, 'close': 725.16, 'volume': 1976205}
- `00:50:15` 1-hour bars, one name              HTTP 200, 18 rows, 0.00 MB, 0.1 s; earliest row {'date': '2026-11-24 09:30:00', 'open': 715.15, 'low': 712.14, 'high': 720.93, 'close': 714.78, 'volume': 15819466}
- `00:50:15` daily bars, one name, since 1990   HTTP 200, 21 rows, 0.00 MB, 0.1 s; earliest row {'symbol': 'SPY', 'date': '1993-01-29', 'open': 43.97, 'high': 43.97, 'low': 43.75, 'close': 43.94, 'volume': 1003200, 'change': -0.03, 'changePercent
## 3. FMP's splits, dividends, news

- `00:50:15` splits calendar, 30 days       HTTP 200, 304 rows; a row: {'symbol': '0271.HK', 'date': '2026-11-27', 'numerator': 1, 'denominator': 10, 'splitType': 'stock-split'}
- `00:50:16` dividends calendar, 30 days    HTTP 200, 4000 rows; a row: {'symbol': 'ACVT', 'date': '2026-11-27', 'recordDate': '2026-11-27', 'paymentDate': '2026-11-30', 'declarationDate': '', 'adjDividend': 0.03, 'dividend': 0.03, 'yield': 1
- `00:50:16` stock news, latest             HTTP 200, 20 rows; a row: {'symbol': 'LAW', 'publishedDate': '2026-11-29 19:35:00', 'publisher': 'GlobeNewsWire', 'title': 'ROSEN, A GLOBAL AND LEADING LAW FIRM, Encourages Intel Corporation Inves
- `00:50:16` market holidays                HTTP 200, 12 rows; a row: {'exchange': 'NASDAQ', 'date': '2026-11-27', 'name': 'Day after Thanksgiving (early close)', 'isClosed': None, 'adjOpenTime': None, 'adjCloseTime': '13:00', 'isFullyClose
- `00:50:16` market hours                   HTTP 200, 1 rows; a row: {'exchange': 'NASDAQ', 'name': 'NASDAQ', 'openingHour': 'CLOSED', 'closingHour': 'CLOSED', 'timezone': 'America/New_York', 'isMarketOpen': False}
- `00:50:16` FMP bytes on the wire for this whole probe: 6.0 MB
## 4. The EODHD and Alpha Vantage keys already held

- `00:50:16` EODHD whole US market, last day    HTTP 401, None rows, 0.00 MB - Unauthorized
- `00:50:17` EODHD one name, daily              HTTP 401, None rows, 0.00 MB - Unauthorized
- `00:50:17` EODHD one name, delayed quote      HTTP 401, None rows, 0.00 MB - Unauthorized
- `00:50:17` EODHD one name, 5-minute bars      HTTP 401, None rows, 0.00 MB - Unauthorized
- `00:50:17` EODHD plan                         HTTP 200, None rows, 0.00 MB - {'subscriptionType': 'monthly', 'apiRequests': 3, 'dailyRateLimit': 20, 'paymentMethod': 'Not Available'}
- `00:50:18` Alpha Vantage one name, daily       HTTP 200 - {     "Meta Data": {         "1. Information": "Daily Prices (open, high, low, close) and Volumes",         "2. Symbol": "SPY",         "3. Last Refreshed": "20
## 5. Cboe's delayed option chains against Massive's

- `00:50:18` a browser's headers    cdn.cboe.com/api/global/delayed_quotes/options/SPY.json                HTTP 200 0.77 MB 12982 contracts as of 2026-11-28 01:04:58; a contract holds ['ask', 'ask_size', 'bid', 'bid_size', 'change', 'delta', 'gamma', 'high', 'iv', 'last_trade_price', 'last_trade_time', 'low', 'open', 'open_interest', 'option', 'percent_change', 'prev_day_close', 'rho', 'theo', 'theta', 'tick', 'vega', 'volume']
- `00:50:19` a browser's headers    www.cboe.com/delayed_quote/api/options/SPY                             HTTP 403 0.00 MB <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 old
- `00:50:19` a plain client         cdn.cboe.com/api/global/delayed_quotes/options/SPY.json                HTTP 403 0.00 MB <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 old
- `00:50:19` a plain client         www.cboe.com/delayed_quote/api/options/SPY                             HTTP 403 0.00 MB <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 old
- `00:50:19` curl                   cdn.cboe.com/api/global/delayed_quotes/options/SPY.json                HTTP 403 0.00 MB <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 old
- `00:50:19` curl                   www.cboe.com/delayed_quote/api/options/SPY                             HTTP 403 0.00 MB <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 old
- `00:50:19` Massive's first 250 SPY contracts: 250 are in Cboe's chain of 12982; open interest Cboe over Massive, median 1.0; Massive / Cboe: ['SPY261130C00570000 open interest 1204 / 1204.0, implied volatility 0 / 0.0, delta 0 / 0.9998', 'SPY261130C00655000 open interest 1630 / 1630.0, implied volatility 0 / 0.0, delta 0 / 0.9971', 'SPY261130C00660000 open interest 1573 / 1573.0, implied volatility 0 / 0.0, delta 0 / 0.9965', 'SPY261130C00665000 open interest 2148 / 2148.0, implied volatility 0 / 0.0, delta 0 / 0.9957', 'SPY261130C00670000 open interest 1770 / 1770.0, implied volatility 0 / 0.0, delta 0 / 0.9947']
## 6. Nasdaq's public screeners and option chain, OCC's open interest

- `00:50:20` stocks screener: HTTP 200, 0.37 MB, 7372 rows; 6247 of Massive's 12450 tickers; last sale equal to Massive's close of 2026-11-27 within 0.1% on 6.4%; volume over Massive's, median 2.051
- `00:50:22` ETF screener: HTTP 200, 0.00 MB, 0 rows as of None; a row holds ['asOf', 'headers', 'rows']; 0 of them are Massive tickers
- `00:50:26` option chain, one name     HTTP 200 0.20 MB 5000 rows of 6175; keys ['filterlist', 'lastTrade', 'table', 'totalRecord']; a row: {'expirygroup': '', 'expiryDate': 'Nov 30', 'c_Last': '240.29', 'c_Change': '8.76', 'c_Bid': '241.02', 'c_Ask': '245.46', 'c_Volume': '6', 'c_Openinterest': '26', 'c_colour': True, 'strike': '485.00', 'p_Last': '0.01', 'p_Change': '--', 'p_Bid': '--', 'p_Ask':
- `00:50:39` option greeks, one name    HTTP 200 0.01 MB 292 rows of None; keys ['filters', 'pageTitle', 'table']; a row: {'cDelta': 0.92182, 'cGamma': 0.00268, 'cRho': 0.05104, 'cTheta': -1.32544, 'cVega': 0.09822, 'cIV': 0.0, 'strike': 657.0, 'pDelta': -0.00298, 'pGamma': 0.00033, 'pRho': -0.00019, 'pTheta': -0.03998, 'pVega': 0.00611, 'pIV': 0.0, 'url': '/market-activity/etf/s
- `00:50:42` 5-minute chart, one name   HTTP 200 0.02 MB 781 rows of None; keys ['chart', 'company', 'deltaIndicator', 'events', 'exchange', 'isNasdaq100', 'lastSalePrice', 'netChange']; a row: {'z': {'dateTime': '4:03 AM ET', 'value': '730.90'}, 'x': 1795752180000, 'y': 730.9}
- `00:50:43` OCC series for SPY: HTTP 200, 9068 series; header lines ['Series Search Results for SPY', 'Products for this underlying symbol are traded on: ', 'AMEX ARCA BATS BOX C2 CBOE EDGX EMLD GEM IEX ISE MCRY MEMX MIAX MPRL MXTO NOBO NSDQ PHLX S', '\t\tSeries/contract\t\tStrike\t\t\tOpen Interest\t\t\t']; a row ['ProductSymbol', 'year', 'Month', 'Day', 'Integer', 'Dec', 'C/P', 'Call', 'Put', 'Position Limit', '']; call + put open interest summed 3218373171914
- `00:50:43` ✅ dry probe done: nothing was written, nothing was invoked

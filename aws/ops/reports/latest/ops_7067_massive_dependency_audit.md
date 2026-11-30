# 7067 - what the system gets from Massive (Polygon), what the warehouse holds, and which free sources answer, 2026-11-30T00:45+00:00

**Status:** success  
**Duration:** 47.7s  
**Finished:** 2026-11-30T00:46:18+00:00  

## Data

| failed_checks | fmp_sessions_compared | massive_families_answering | massive_families_asked | newest_whole_session |
|---|---|---|---|---|
| 0 | 0 | 20 | 23 | 2026-11-27 |

## Log
## 1. Provider keys the system holds (names only)

- `00:45:32` 136 parameters in all; market-data providers by name: ['/justhodl/alphavantage/api-key', '/justhodl/cmc/api-key', '/justhodl/cryptoquant/token', '/justhodl/cryptoquant_api', '/justhodl/eodhd_api', '/justhodl/fmp/api-key', '/justhodl/massive-api-key', '/justhodl/nasdaq-datalink/api-key', '/justhodl/polygon/api-key']
- `00:45:32` keys of providers with a free plan already held: ['/justhodl/alphavantage/api-key', '/justhodl/eodhd_api']
## 2. What Massive answers today (status, count; the key goes in a header)

- `00:45:32` the key is read from /justhodl/massive-api-key (32 characters, never printed)
- `00:45:32` grouped daily 2026-11-27           HTTP 200  12468 results  0.2 s
- `00:45:32` day bars, one ticker               HTTP 200  9 results  0.0 s
- `00:45:32` day bars, 20 years back            HTTP 403    0.0 s - Your plan doesn't include this data timeframe. Please upgrade your plan at https://polygon.io/pricing
- `00:45:32` 5-minute bars                      HTTP 200  156 results  0.1 s
- `00:45:32` snapshot, whole market             HTTP 200  3 results  0.0 s  fields ['day', 'min', 'prevDay', 'ticker', 'todaysChange', 'todaysChangePerc', 'updated']
- `00:45:32` options chain snapshot             HTTP 200  250 results  0.1 s  a row holds ['day', 'details', 'greeks', 'open_interest', 'underlying_asset']
- `00:45:32` option contracts list              HTTP 200  5 results  0.1 s
- `00:45:32` tickers list                       HTTP 200  5 results  0.1 s
- `00:45:32` ticker details                     HTTP 200  1 results  0.1 s  fields ['active', 'address', 'branding', 'cik', 'composite_figi', 'currency_name', 'description', 'homepage_url', 'list_date', 'locale', 'market', 'market_cap']
- `00:45:32` splits                             HTTP 200  5 results  0.0 s
- `00:45:32` dividends                          HTTP 200  5 results  0.0 s
- `00:45:33` market holidays                    HTTP 200  24 results  0.0 s
- `00:45:33` ETF fund flows (ETF Global)        HTTP 200  5 results  0.1 s  fields ['composite_ticker', 'effective_date', 'fund_flow', 'nav', 'processed_date', 'shares_outstanding']
- `00:45:33` ETF constituents (ETF Global)      HTTP 200  5 results  0.1 s
- `00:45:33` ETF profiles (ETF Global)          HTTP 200  5 results  0.1 s
- `00:45:33` short interest                     HTTP 200  5 results  0.1 s
- `00:45:33` short volume                       HTTP 200  5 results  0.0 s
- `00:45:33` crypto day bars                    HTTP 200  13 results  0.1 s
- `00:45:33` currency day bars                  HTTP 200  12 results  0.0 s
- `00:45:33` index day bars                     HTTP 403    0.1 s - You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `00:45:33` news                               HTTP 200  5 results  0.0 s
- `00:45:33` related companies                  HTTP 200  10 results  0.0 s
- `00:45:33` last trade (real time)             HTTP 403    0.0 s - You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `00:45:33` answering today: 20 of 23 families asked; refused or gone: ['day bars, 20 years back (403)', 'index day bars (403)', 'last trade (real time) (403)']
## 3. What the warehouse holds of it

- `00:45:33` data/warm/polygon-full/grouped/              {'n': 1321, 'mb': 435.8, 'first': '2021/2021-08-26.json.gz', 'last': '2026/2026-11-27.json.gz', 'newest': '11-28 02:29', 'capped': False}
- `00:45:36` data/warm/polygon-full/eod/                  {'n': 21217, 'mb': 330.6, 'first': 'A.json.gz', 'last': 'manifest.json', 'newest': '11-29 03:10', 'capped': False}
- `00:45:37` data/warm/tv-bars/universe/                  {'n': 650, 'mb': 61.9, 'first': 'AMEX__SPY.json.gz', 'last': '_index.json', 'newest': '11-29 23:58', 'capped': False}
- `00:45:37` data/warm/fmp-bank/eod-bulk/                 {'n': 469, 'mb': 114.2, 'first': '2000/2000-01-03.csv.gz', 'last': '2001/2001-10-23.csv.gz', 'newest': '11-29 23:25', 'capped': False}
- `00:45:39` data/warm/fmp/historical-price-eod-full/     {'n': 18548, 'mb': 1058.5, 'first': '.ALPHAUSD.json.gz', 'last': '^XSP.json.gz', 'newest': '11-29 22:52', 'capped': False}
- `00:45:39` folders of data/warm/polygon-full/: ['_state', 'eod', 'grouped', 'reference']
- `00:45:39` the forming-bar file: {'session': '2026-11-27', 'as_of': '2026-11-27T21:40:28+00:00', 'n': 12448, 'delay_minutes': 15}
- `00:45:39` the Polygon bank has 32 folders
- `00:45:39`    _state                             {'n': 1, 'mb': 0.0, 'first': 'state.json', 'last': 'state.json', 'newest': '11-29 22:53', 'capped': False}
- `00:45:39`    conditions                         {'n': 3, 'mb': 0.0, 'first': 'crypto.json.gz', 'last': 'stocks.json.gz', 'newest': '11-29 22:42', 'capped': False}
- `00:45:39`    dividends                          {'n': 295, 'mb': 110.6, 'first': '2000-08.json.gz', 'last': '2026-11.json.gz', 'newest': '11-27 11:29', 'capped': False}
- `00:45:40`    etf-global-constituents            {'n': 5677, 'mb': 3713.1, 'first': 'AAA.json.gz', 'last': 'ZVOL.json.gz', 'newest': '11-29 22:47', 'capped': False}
- `00:45:40`    etf-global-fund-flows-by-date      {'n': 2, 'mb': 2.3, 'first': '2026-10.json.gz', 'last': '2026-11.json.gz', 'newest': '11-29 11:03', 'capped': False}
- `00:45:41`    etf-global-fund-flows              {'n': 5831, 'mb': 80.3, 'first': 'AAA.json.gz', 'last': 'ZVOL.json.gz', 'newest': '11-29 22:43', 'capped': False}
- `00:45:42`    etf-global-profiles                {'n': 5892, 'mb': 67.0, 'first': 'AAA.json.gz', 'last': 'ZVOL.json.gz', 'newest': '11-29 22:48', 'capped': False}
- `00:45:42`    exchanges                          {'n': 4, 'mb': 0.0, 'first': 'crypto.json.gz', 'last': 'stocks.json.gz', 'newest': '11-21 22:45', 'capped': False}
- `00:45:42`    grouped-crypto                     {'n': 36, 'mb': 0.5, 'first': '2026/2026-10-23.json.gz', 'last': '2026/2026-11-28.json.gz', 'newest': '11-29 12:17', 'capped': False}
- `00:45:42`    grouped-fx                         {'n': 26, 'mb': 1.4, 'first': '2026/2026-10-23.json.gz', 'last': '2026/2026-11-27.json.gz', 'newest': '11-29 11:03', 'capped': False}
- `00:45:42`    ipos                               {'n': 216, 'mb': 0.4, 'first': '2008-12.json.gz', 'last': '2026-11.json.gz', 'newest': '11-27 22:42', 'capped': False}
- `00:45:42`    market-holidays                    {'n': 5, 'mb': 0.0, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-28 10:50', 'capped': False}
- `00:45:42`    market-status-now                  {'n': 36, 'mb': 0.0, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 22:41', 'capped': False}
- `00:45:50`    minute-bars                        {'n': 65002, 'mb': 495.5, 'first': 'AAAU/2025-04/2025-04-23.json.gz', 'last': 'ZVOL/2026-11/2026-11-27.json.gz', 'newest': '11-29 22:44', 'capped': False}
- `00:45:50`    options-contracts-expired          {'n': 296, 'mb': 74.5, 'first': 'AAAU.json.gz', 'last': 'ZTS.json.gz', 'newest': '11-29 22:53', 'capped': False}
- `00:45:50`    options-contracts                  {'n': 290, 'mb': 2.5, 'first': 'AAAU.json.gz', 'last': 'ZTS.json.gz', 'newest': '11-28 13:27', 'capped': False}
- `00:45:52`    related-companies                  {'n': 13394, 'mb': 1.4, 'first': 'A.json.gz', 'last': 'ZYN.json.gz', 'newest': '11-29 22:49', 'capped': False}
- `00:45:53`    short-interest                     {'n': 13339, 'mb': 24.8, 'first': 'A.json.gz', 'last': 'ZYN.json.gz', 'newest': '11-29 13:53', 'capped': False}
- `00:45:55`    short-volume                       {'n': 13389, 'mb': 243.4, 'first': 'A.json.gz', 'last': 'ZYN.json.gz', 'newest': '11-29 22:50', 'capped': False}
- `00:45:55`    snapshot-gainers                   {'n': 34, 'mb': 0.1, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 10:57', 'capped': False}
- `00:45:55`    snapshot-losers                    {'n': 34, 'mb': 0.1, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 10:57', 'capped': False}
- `00:45:55`    snapshot-stocks-all                {'n': 36, 'mb': 65.8, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 22:42', 'capped': False}
- `00:45:55`    splits                             {'n': 320, 'mb': 1.5, 'first': '1993-06.json.gz', 'last': '2026-11.json.gz', 'newest': '11-27 22:42', 'capped': False}
- `00:45:57`    ticker-details                     {'n': 13428, 'mb': 7.9, 'first': 'A.json.gz', 'last': 'ZYN.json.gz', 'newest': '11-29 22:47', 'capped': False}
- `00:45:59`    ticker-events                      {'n': 13372, 'mb': 2.9, 'first': 'A.json.gz', 'last': 'ZYN.json.gz', 'newest': '11-29 22:50', 'capped': False}
- `00:45:59`    ticker-types                       {'n': 5, 'mb': 0.0, 'first': 'crypto.json.gz', 'last': 'stocks.json.gz', 'newest': '11-21 22:45', 'capped': False}
- `00:45:59`    tickers-crypto                     {'n': 3, 'mb': 0.0, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '10-26 22:42', 'capped': False}
- `00:45:59`    tickers-fx                         {'n': 3, 'mb': 0.1, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-06 10:13', 'capped': False}
- `00:45:59`    tickers-indices                    {'n': 30, 'mb': 3.6, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 12:13', 'capped': False}
- `00:45:59`    tickers-otc                        {'n': 30, 'mb': 17.2, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-27 15:39', 'capped': False}
- `00:45:59`    tickers-stocks-active              {'n': 36, 'mb': 17.9, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-29 14:40', 'capped': False}
- `00:45:59`    tickers-stocks-inactive            {'n': 26, 'mb': 25.0, 'first': 'daily/2026-10-25.json.gz', 'last': 'latest.json.gz', 'newest': '11-28 10:50', 'capped': False}
- `00:45:59` the coverage document on polygon (2026-11-29T06:47:24.427762+00:00): {'plan': 'Massive/Polygon: Stocks (15-min delayed, 5-year history), Options, Futures Basic, ETF Global; trades/quotes and Benzinga NOT entitled (ops 6641 probe)', 'banks': 1, 'legacy_lanes': 6, 'served': 31, 'served_n': 31, 'refused': 1, 'untested': 0, 'coverage': 0.969, 'phase': 'BACKFILL', 'objects_banked': 376076, 'gb_banked': 12.318, 'skipped': 8, 'catalog_cards': 3}
- `00:45:59`    refused: [['snapshot-indices', 'http403']]
- `00:45:59`    skipped: [{'path': '/v2/last/trade, /v3/trades, /v3/quotes, /v2/last/nbbo', 'why': 'NOT_AUTHORIZED on this key (ops 6641 probe) - trades/quotes need Stocks Developer/Advanced'}, {'path': '/vX/reference/financials', 'why': '410 GONE (deprecated) and never entitled; FMP Ultimate is the statements source (justhodl-fmp-bank)'}, {'path': '/benzinga/v1/*', 'why': '403 NOT_AUTHORIZED since 2026-07-15; the FMP calendar shim carries the fleet'}, {'path': '/v3/snapshot/options/{underlying} for every underlying', 'why': "the options desks pull their universes daily (SPY/QQQ/IWM/HYG + the scanner's <=300 names); a whole-market chain is ~1.5 M contracts a day"}, {'path': '/v2/aggs/ticker/O:*, C:*, X:* (per contract / pair)', 'why': 'derivable from the grouped daily files and daily snapshots banked here; per-contract bars for every contract would be millions of calls'}, {'path': 'websockets, flat files', 'why': 'Stocks Advanced only; the Worker /stream polls the delayed snapshot (labelled)'}, {'path': '/v1/open-close/{T}/{date}', 'why': 'the same OHLC as the grouped-daily row already banked by justhodl-polygon-full'}, {'path': '/v1/indicators/* (sma/ema/macd/rsi)', 'why': 'derived from banked bars; computed on our own data'}]
## 4. The FMP whole-market file against Massive's, session by session

- `00:45:59` Massive's whole-market sessions in the warehouse: 1321, 2021-08-26 to 2026-11-27; a key looks like data/warm/polygon-full/grouped/2026/2026-11-27.json.gz
- `00:45:59`    its shape: dict with ['adjusted', 'count', 'queryCount', 'request_id', 'results', 'resultsCount', 'status']; {'T': 'WVVIP', 'v': 27768, 'vw': 2.807, 'o': 2.9, 'c': 2.75, 'h': 2.9, 'l': 2.75, 't': 1795813200000, 'n': 669}
- `00:45:59` 2026-11-27: Massive's file data/warm/polygon-full/grouped/2026/2026-11-27.json.gz (12450 rows), FMP's file 2026-11-27.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-26: Massive's file None (0 rows), FMP's file 2026-11-26.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-25: Massive's file data/warm/polygon-full/grouped/2026/2026-11-25.json.gz (12616 rows), FMP's file 2026-11-25.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-24: Massive's file data/warm/polygon-full/grouped/2026/2026-11-24.json.gz (12630 rows), FMP's file 2026-11-24.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-23: Massive's file data/warm/polygon-full/grouped/2026/2026-11-23.json.gz (12854 rows), FMP's file 2026-11-23.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-20: Massive's file data/warm/polygon-full/grouped/2026/2026-11-20.json.gz (12667 rows), FMP's file 2026-11-20.csv.gz (0 rows) - not both there
- `00:45:59` 2026-11-19: Massive's file data/warm/polygon-full/grouped/2026/2026-11-19.json.gz (12601 rows), FMP's file 2026-11-19.csv.gz (0 rows) - not both there
- `00:46:00` 2026-11-18: Massive's file data/warm/polygon-full/grouped/2026/2026-11-18.json.gz (12615 rows), FMP's file 2026-11-18.csv.gz (0 rows) - not both there
## 5. Free sources, asked from the runner without a key

- `00:46:00` Stooq, one symbol's daily history        HTTP 200  0.4 s  2 rows, header <!DOCTYPE html><html><head><meta charset="utf-8"><meta name=, last row </script></body></html>
- `00:46:00` Stooq, 5-minute bars                     HTTP 200  0.3 s  2 rows, header <!DOCTYPE html><html><head><meta charset="utf-8"><meta name=, last row </script></body></html>
- `00:46:00` Cboe delayed options chain SPY           HTTP 403  0.1 s  �      ��Wmo�6��_qр�B�N�4�m[�:�[Sl�0�HY\(Q�(+F���#)��K�[�Ԥx|x�����������2���hvL�o"i��^�
- `00:46:00` Cboe delayed options chain AAPL          HTTP 403  0.0 s  �      ��Wmo�6��_qр�B�N_��6th��؆�(���P�FQV�.�}GR��d+��I����g�o޽����%d&���옐O"i��^|�`f 
- `00:46:00` Cboe delayed options chain PLUG          HTTP 403  0.0 s  �      ��Wmo�6��_qр�B�N�c[��f@���[Q%RJ�(ʊ���HJ���l�V 5)�=������/��?�����2:��I� \]��
- `00:46:00` Cboe delayed options chain _SPX          HTTP 403  0.0 s  �      ��Wmo�6��_qр�B�N_��6th��؆�(���P�FQV�.�}GR��d+��I����g�o޽����%d&���옐O"i��^|�`f 
- `00:46:00` Cboe delayed quote, a stock              HTTP 403  0.0 s  �      ��Wmo�6��_qр�B�N���ְ��ú6�6C@��Ņ5��bt��;��-�$k�HM�ǇwϽ�8;~�ӛ���_Afr͎	�]� \_��?"��H
- `00:46:01` Nasdaq Trader symbol directory, nasdaqlisted HTTP 200  0.2 s  5608 rows, columns Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares
- `00:46:01` Nasdaq Trader symbol directory, otherlisted HTTP 200  0.1 s  7701 rows, columns ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol
- `00:46:01` Nasdaq Trader symbol directory, nasdaqtraded HTTP 200  0.3 s  13309 rows, columns Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares
- `00:46:04` Nasdaq screener, every stock             HTTP 200  3.3 s  7372 rows, as of None, a row holds ['country', 'industry', 'ipoyear', 'lastsale', 'marketCap', 'name', 'netchange', 'pctchange', 'sector', 'symbol', 'url', 'volume']
- `00:46:06` Nasdaq screener, every ETF               HTTP 200  2.2 s  0 rows, as of None, a row holds ['data', 'dataAsOf']
- `00:46:10` Nasdaq, one symbol's quote               HTTP 200  3.0 s  {'lastSalePrice': '$728.68', 'netChange': '+11.98', 'percentageChange': '+1.67%', 'deltaIndicator': 'up', 'lastTradeTimestamp': 'Nov 27, 2026', 'isRealTime': False, 'bidPrice': 'N/A', 'askPrice': 'N/A'}
- `00:46:12` Nasdaq, one symbol's daily history       HTTP 200  2.2 s  8 rows, a row holds {'date': '11/25/2026', 'close': '716.70', 'volume': '73,112,800', 'open': '703.20', 'high': '718.43', 'low': '695.45'}
- `00:46:15` Nasdaq, one symbol's option chain        HTTP 200  2.9 s  keys ['filterlist', 'lastTrade', 'table', 'totalRecord']
- `00:46:15` Yahoo chart, daily                       HTTP 429  0.0 s  Too Many Requests

- `00:46:15` Yahoo chart, 5-minute                    HTTP 429  0.0 s  Too Many Requests

- `00:46:15` FINRA daily short-sale volume            HTTP 200  0.1 s  12523 rows, header Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market, SPY 20261127|SPY|6687480.875506|2015|13152793.544070|B,Q,N
- `00:46:16` OCC, open interest by series             HTTP 200  0.7 s  9074 lines; line 7: SPY   		2026	11	27	500	000	C P 	0	2959	360000000
- `00:46:16` OCC, daily volume by symbol              HTTP 200  0.5 s  52 lines, first Daily OCC Contract Volume - November 2026
- `00:46:16` SPDR, a fund's daily NAV and shares file HTTP 200  0.2 s  279341 bytes (a spreadsheet)
- `00:46:16` SPDR, a fund's daily holdings file       HTTP 200  0.2 s  54494 bytes (a spreadsheet)
- `00:46:17` iShares, a fund's daily holdings file    HTTP 200  0.8 s  1658 lines; the head says ['<!DOCTYPE html>', '<html xmlns="http://www.w3.org/1999/xhtml" prefix="og: http:', '<head>', '<link rel="preload" href="/blk-one02-c-assets/include/bundle', '<link rel="preload" href="/blk-one02-c-assets/include/bundle', '<link rel="preload" href="/blk-one02-c-assets/include/bundle', '<link rel="preload" href="/blk-one02-c-assets/include/bundle', '<link rel="preload" href="/blk-one02-c-assets/include/bundle', '<link rel="preload" href="/blk-one02-c-assets/include/bundle']
- `00:46:18` Invesco, a fund's daily holdings file    HTTP 200  0.3 s  3768 lines, header <!--
- `00:46:18` Vanguard, a fund's price and NAV         HTTP 404  0.1 s  �      ��}{�Ƒ/��?�s��L�����̜�(ޕ�#'����;�~ S�Ii�$>��ԯ ��H͌g3�@��KuuuuUuu��_��wg����Hο����
- `00:46:18` Coinbase, daily candles                  HTTP 200  0.0 s  350 candles, newest [1795996800, 59775.35, 60072.65, 59938.79, 60025.48, 354.91869605]
- `00:46:18` Kraken, daily candles                    HTTP 200  0.0 s  721 candles
- `00:46:18` Binance, daily candles                   HTTP 451  0.0 s  {
  "code": 0,
  "msg": "Service unavailable from a restricted location according to 'b. Eligibility
- `00:46:18` ECB, daily reference rates               HTTP 200  0.3 s  29 currencies, 2026-11-27
- `00:46:18` Frankfurter, daily rates on the dollar   HTTP 200  0.0 s  29 currencies, 2026-11-27
- `00:46:18` Treasury, daily par yield curve          HTTP 200  0.4 s  18 rows, header Date,"1 Mo","1.5 Month","2 Mo","3 Mo","4 Mo","6 Mo","1 Yr",", last row 11/02/2026,4.05,4.09,4.16,4.21,4.19,4.25,4.38,4.59,4.65,4.70,4.79,4.91
- `00:46:18` ✅ audit done: nothing was written, nothing was invoked

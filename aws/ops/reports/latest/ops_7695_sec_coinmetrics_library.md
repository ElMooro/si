# ops 7695 - SEC nested quarters, Coin Metrics first fill, library rebuild

**Status:** success  
**Duration:** 582.7s  
**Finished:** 2026-12-13T05:13:41+00:00  

## Data

| failures |
|---|
| 0 |

## Log
## A. SEC market structure 1.0.2

- `05:03:59` code (datetime.datetime(2026, 12, 13, 4, 52, 37, tzinfo=datetime.timezone.utc), 'Successful')
- `05:07:11` quarters done 51, errors {}; summary quarters 51 series 491 first 2012-01-03 last 2026-09-30
- `05:07:11` OK   2012 Q1 and 2014 Q1 read (51 quarters)
## B. Coin Metrics first fill

- `05:07:11` code (datetime.datetime(2026, 12, 13, 5, 3, 51, tzinfo=datetime.timezone.utc), 'Successful')
- `05:11:54` round 1 (283 s): {"catalogue_assets": 3637, "volume_only_left_out": 1738, "over_point_cap": 0, "chosen": 1899, "filled": 1899, "coins": 1899, "series": 11381, "points": 9626322, "parts": 7, "fetched_this_run": 1899, "left": 0, "errors": {}, "bitcoin_latest": {"PriceUSD": ["2026-12-12", 47567.57779], "CapMrktCurUSD": ["2026-12-12", 957275554000.0], "CapMVRVCur": ["2026-12-12", 0.9339439798], "HashRate": ["2026-12-12", 1056844348.0], "AdrActCnt": ["2026-12-12", 608174.0]}}
- `05:11:54` OK   Coin Metrics: 1899 coins, 11381 series, 9626322 points, left 0
- `05:11:54` OK   bitcoin price present
## C. provider series sec-midas + coinmetrics

- `05:11:55` provider-series code (datetime.datetime(2026, 12, 13, 5, 10, 28, tzinfo=datetime.timezone.utc), 'Successful'); ready True
- `05:12:56` sec-midas: status built series 491 shards 10 note The SEC's MIDAS market structure metrics added up across every security: daily trades, cancels, odd lots, hidden trades, order and trade volume, and the SEC's own ratios, for all securities, stocks, ETFs, each exchange and stocks by market-cap decile. 51 quarterly files from 2012_q1 to 2026_q3.
- `05:12:56` sec-midas categories (4): [('Every security', 18), ('By security type', 36), ('Stocks by market-cap decile', 180), ('By exchange', 257)]
- `05:12:56` OK   sec-midas built with 491 series
- `05:12:56` coinmetrics: status built series 11381 shards 65 note Coin Metrics community data, daily: active addresses, transactions, hash rate, fees, issuance, supply, market cap, MVRV, exchange inflows and outflows, reference rates and price for every coin that has more than a trading volume figure, bitcoin since 2009. Free community data under CC BY-NC 4.0, cre
- `05:12:56` coinmetrics categories (1899): [('Bitcoin (BTC)', 28), ('Ethereum (ETH)', 28), ('Litecoin (LTC)', 23), ('Dogecoin (DOGE)', 23), ('Ethereum Classic (ETC)', 23), ('Zcash (ZEC)', 23), ('Bitcoin Cash (BCH)', 23), ('Bitcoin SV (BSV)', 23), ('DASH', 22), ('Stellar (XLM)', 22), ('Tezos (XTZ)', 22), ('DigiByte (DGB)', 21), ('Verge (XVG)', 21), ('NEO', 21), ('Cardano (ADA)', 21), ('Algorand (ALGO)', 21), ('Internet Computer (ICP)', 21), ('XRP', 20), ('Monero (XMR)', 20), ('Tether (USDT)', 19), ('NEM (XEM)', 19), ('Decred (DCR)', 19), ('Gnosis (GNO)', 19), ('Basic Attention Token (BAT)', 19), ('Powerledger (POWR)', 19), ('Civic (CVC)', 19), ('Status (SNT)', 19), ('OMG Network (OMG)', 19), ('FUNToken (FUN)', 19), ('BNB', 19)]
- `05:12:56` OK   coinmetrics built with 11381 series
## D. data library

- `05:13:41` library: {"engine": "justhodl-data-library", "version": "1.2.1", "generated_at": "2026-12-13T05:12:56+00:00", "how": "Every row opens: a series on the chart (/chart.html?s=<id>), a dataset's series through the data proxy (/browse?ds=<id>), a stock or fund on the chart (/chart.html?symbol=<ticker>). Providers whose data JustHodl keeps as files, not as series, list those files.", "rule": "S&P 500 first where the provider has it; stocks list the industry leaders largest first; series inside a category are listed most used first."}
- `05:13:41` library imf: {"slug": "imf", "name": "IMF", "group": "international", "api": "dataservices.imf.org", "series": 10113, "datasets": 233, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 501, "mb": 3737.48, "freshest_h": 0.1, "level": "series", "n_categories": 5, "desks": []}
- `05:13:41` library oecd: {"slug": "oecd", "name": "OECD", "group": "international", "api": "sdmx.oecd.org/public/rest", "series": 3849, "datasets": 1557, "symbols": 0, "series_in_datasets": null, "stored_series": 1557, "files": 1523, "mb": 1342.21, "freshest_h": 11.7, "level": "series", "n_categories": 20, "desks": []}
- `05:13:41` library bis: {"slug": "bis", "name": "BIS (Bank for International Settlements)", "group": "international", "api": "stats.bis.org/api/v1", "series": 1332, "datasets": 29, "symbols": 0, "series_in_datasets": null, "stored_series": 29, "files": 61, "mb": 58.15, "freshest_h": 0.1, "level": "series", "n_categories": 
- `05:13:41` library census: {"slug": "census", "name": "US Census Bureau (series)", "group": "us-official", "api": null, "series": 14280, "datasets": 21, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": null, "mb": null, "freshest_h": null, "level": "series", "n_categories": 23, "desks": [["/census.htm
- `05:13:41` library cboe: {"slug": "cboe", "name": "Cboe", "group": "markets", "api": "cdn.cboe.com", "series": 77, "datasets": 1, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 11, "mb": 0.36, "freshest_h": 19.7, "level": "series", "n_categories": 2, "desks": []}
- `05:13:41` library regionalfed: {"slug": "regionalfed", "name": "Regional Federal Reserve Banks", "group": "central-banks", "api": null, "series": 3131, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": null, "mb": null, "freshest_h": null, "level": "series", "n_categories": 30, "desks": []}
- `05:13:41` library cftc: {"slug": "cftc", "name": "CFTC (Commitments of Traders)", "group": "us-official", "api": "publicreporting.cftc.gov", "series": 51559, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 191, "mb": 237.24, "freshest_h": 0.1, "level": "series", "n_categories": 18, 
- `05:13:41` library occ: {"slug": "occ", "name": "OCC \u2014 options volume", "group": "us-official", "api": "theocc.com", "series": 0, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 4, "mb": 0.05, "freshest_h": 23.9, "level": "files", "n_categories": 0, "desks": []}
- `05:13:41` library snb: {"slug": "snb", "name": "Swiss National Bank", "group": "central-banks", "api": "data.snb.ch", "series": 0, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 24, "mb": 27.06, "freshest_h": 0.1, "level": "files", "n_categories": 0, "desks": [["/snb-detail.html",
- `05:13:41` library coinmetrics: {"slug": "coinmetrics", "name": "CoinMetrics \u2014 community", "group": "markets", "api": "community-api.coinmetrics.io", "series": 11381, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 11, "mb": 0.29, "freshest_h": 0.3, "level": "series", "n_categories": 1
- `05:13:41` library sec-midas: {"slug": "sec-midas", "name": "SEC MIDAS \u2014 market structure", "group": "companies", "api": "sec.gov/marketstructure", "series": 491, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 52, "mb": 7130.63, "freshest_h": 19.7, "level": "series", "n_categories":
- `05:13:41` OK   library rebuilt

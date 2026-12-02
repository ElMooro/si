# 7148 - the stand-in's reference rungs: rehearsal (read-only), 2026-12-02T03:28+00:00

**Status:** success  
**Duration:** 22.3s  
**Finished:** 2026-12-02T03:28:25+00:00  

## Log
## 1. the list of tickers

- `03:28:06` common stocks: stand-in 5299 rows in 6 pages (0.3 s); Massive 5299 rows in 6 pages; only ours 0 []; only Massive's 0 []
- `03:28:06` ✅ common stocks: the stand-in's list is Massive's within 1% (0 names apart of 5299), no name twice
- `03:28:06` ✅ common stocks: a name's type is the one Massive gives (0 differ [])
- `03:28:13` every US listing: stand-in 13271 rows in 14 pages (0.3 s); Massive 13271 rows in 14 pages; only ours 0 []; only Massive's 0 []
- `03:28:13` ✅ every US listing: the stand-in's list is Massive's within 1% (0 names apart of 13271), no name twice
- `03:28:13` ✅ every US listing: a name's type is the one Massive gives (0 differ [])
- `03:28:13` the envelope: keys ['count', 'next_url', 'request_id', 'results', 'stand_in', 'status']; a row's keys ['active', 'cik', 'composite_figi', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'share_class_figi', 'ticker', 'type']; stand_in {'source': 'polygon-bank tickers-stocks-active/latest', 'as_of': '2026-12-01', 'listed': 13271}; next_url host https://api.polygon.io/v3/reference/tickers?cursor=j
- `03:28:13` market=crypto: 625 rows on the first page, {'source': 'polygon-bank tickers-crypto/latest', 'as_of': '2026-10-26', 'listed': 625}
- `03:28:13` market=fx: 1000 rows on the first page, {'source': 'polygon-bank tickers-fx/latest', 'as_of': '2026-12-01', 'listed': 1203}
- `03:28:14` market=indices: 1000 rows on the first page, {'source': 'polygon-bank tickers-indices/latest', 'as_of': '2026-11-30', 'listed': 13475}
## 2. details

- `03:28:19` AAPL: ours 351.19 a share ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-29', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 92 ms) | Massive 354.00 a share | the last closes on file [355.58, 358.54, 354, 351.19]
- `03:28:19` MSFT: ours 475.46 a share ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-27', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 65 ms) | Massive 487.20 a share | the last closes on file [489.93, 492.85, 487.2, 475.46]
- `03:28:19` NVDA: ours 156.67 a share ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-27', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 73 ms) | Massive 152.55 a share | the last closes on file [149.3, 150.49, 152.55, 156.67]
- `03:28:19` BRK.B: ours 573.72 a share ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-30', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 61 ms) | Massive 574.12 a share | the last closes on file [579.32, 580.79, 574.12, 574.46]
- `03:28:19` SPY: ours cap None | Massive cap None (a fund carries none)
- `03:28:19` QQQ: ours cap None | Massive cap None (a fund carries none)
- `03:28:19` KO: ours 93.98 a share ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-27', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 100 ms) | Massive 95.94 a share | the last closes on file [97.59, 97.4, 95.94, 93.98]
- `03:28:19` ✅ market cap: on 9 of 9 names ours is the banked share count x the newest close on file
- `03:28:19` ✅ market cap: on 9 of 9 names Massive's own figure is the same share count x one of the last four closes (it trails by a session at this hour)
- `03:28:19` ✅ a name has a market cap from us exactly when it has one from Massive (differ: [])
- `03:28:20` ✅ details carry every field Massive's do (missing: [])
## 3. related companies

- `03:28:20` AAPL: ours ['MSFT', 'GOOGL', 'AMZN', 'GOOG', 'NVDA', 'TSLA', 'META', 'NFLX', 'BRK.B', 'DIS'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-29'} | Massive ['MSFT', 'GOOGL', 'AMZN', 'GOOG', 'NVDA', 'TSLA', 'META', 'NFLX', 'BRK.B', 'DIS']
- `03:28:21` MSFT: ours ['GOOGL', 'GOOG', 'NVDA', 'AMZN', 'META', 'AAPL', 'TSLA', 'ORCL', 'CRM', 'AMD'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-25'} | Massive ['GOOGL', 'GOOG', 'NVDA', 'AMZN', 'META', 'AAPL', 'TSLA', 'ORCL', 'CRM', 'AMD']
- `03:28:21` NVDA: ours ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA', 'AVGO', 'INTC'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-25'} | Massive ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA', 'AVGO', 'INTC']
- `03:28:22` BRK.B: ours ['BRK.A', 'AAPL', 'BAC', 'KO', 'OXY', 'CVX', 'AXP', 'AMZN', 'GOOG', 'GOOGL'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-30'} | Massive ['BRK.A', 'AAPL', 'BAC', 'KO', 'OXY', 'CVX', 'AXP', 'AMZN', 'GOOG', 'GOOGL']
- `03:28:22` SPY: ours [] None | Massive []
- `03:28:23` QQQ: ours [] None | Massive []
- `03:28:23` ✅ related companies: 6 of 6 names agree with Massive's own list (three names of slack; the bank rewrites one every eleven days)
## 4. the whole-market coin and currency files

- `03:28:23` crypto 2026-12-01: ours 381 rows {'source': 'polygon-bank grouped-crypto', 'as_of': '2026-12-02'} (57 ms) | Massive 381 rows; on both 381, close within 0.5% on 380
- `03:28:23` ✅ crypto 2026-12-01: the kept file is Massive's file
- `03:28:24` crypto 2026-11-30: ours 384 rows {'source': 'polygon-bank grouped-crypto', 'as_of': '2026-12-01'} (43 ms) | Massive 384 rows; on both 384, close within 0.5% on 384
- `03:28:24` ✅ crypto 2026-11-30: the kept file is Massive's file
- `03:28:24` fx 2026-12-01: ours 1152 rows {'source': 'polygon-bank grouped-fx', 'as_of': '2026-12-02'} (70 ms) | Massive 1152 rows; on both 1152, close within 0.5% on 1152
- `03:28:24` ✅ fx 2026-12-01: the kept file is Massive's file
- `03:28:25` fx 2026-11-30: ours 1187 rows {'source': 'polygon-bank grouped-fx', 'as_of': '2026-12-01'} (60 ms) | Massive 1187 rows; on both 1187, close within 0.5% on 1187
- `03:28:25` ✅ fx 2026-11-30: the kept file is Massive's file
- `03:28:25` ✅ yesterday's whole-market coin file is kept: the 200-day engine has its newest day
## 5. dividends and splits

- `03:28:25` dividends of KO: NOT answered - no file of this ticker's whole history is on the shelf yet (data/warm/massive-standin/dividends/). The refusal stands; justhodl-corporate-actions keeps the artifact it has (fixed in this change)
- `03:28:25` splits of AAPL: NOT answered - no file of this ticker's whole history is on the shelf yet (data/warm/massive-standin/splits/). The refusal stands; justhodl-corporate-actions keeps the artifact it has (fixed in this change)
## 6. the engines' own loops, Massive switched off for this process only

- `03:28:25` ✅ the resilience engine's universe loop: 5678 common stocks and ADRs
- `03:28:25` ✅ the upside radar's not-a-common-stock set: 7972 names, SPY in it, AAPL not
- `03:28:25` ✅ details through the door: NVDA market cap 3783110490000.0, shares 24147000000
- `03:28:25` ✅ related companies through the door: ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA']
- `03:28:25` ✅ the coin 200-day engine's day file through the door: 358 coins against the dollar, BTC (59626.54, 19911.37675254)
- `03:28:25` not answered -> HTTP 403 for https://api.polygon.io/v3/reference/dividends (the key is not in the error: True)
- `03:28:25` not answered -> HTTP 403 for https://api.polygon.io/v2/reference/news (the key is not in the error: True)
- `03:28:25` not answered -> HTTP 403 for https://api.polygon.io/v3/reference/tickers (the key is not in the error: True)
- `03:28:25` the stand-in's own count: {"asked": 27, "refused": 0, "stood_in": 82, "no_answer": 7, "errors": 0, "bars": 12, "grouped": 6, "snapshot": 0, "options": 0, "reference": 64}
- `03:28:25` ✅ no error inside the stand-in (0)
- `03:28:25` ✅ REHEARSAL CLEAN

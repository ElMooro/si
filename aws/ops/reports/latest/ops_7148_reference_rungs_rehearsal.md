# 7148 - the stand-in's reference rungs: rehearsal (read-only), 2026-12-02T03:25+00:00

**Status:** failure  
**Duration:** 26.1s  
**Finished:** 2026-12-02T03:25:58+00:00  

## Error

```
SystemExit: 1
```

## Log
## 1. the list of tickers

- `03:25:36` common stocks: stand-in 5299 rows in 6 pages (1.1 s); Massive 5299 rows in 6 pages; only ours 0 []; only Massive's 0 []
- `03:25:36` ✅ common stocks: the stand-in's list is Massive's within 1% (0 names apart of 5299), no name twice
- `03:25:36` ✅ common stocks: a name's type is the one Massive gives (0 differ [])
- `03:25:44` every US listing: stand-in 13271 rows in 14 pages (0.3 s); Massive 13271 rows in 14 pages; only ours 0 []; only Massive's 0 []
- `03:25:44` ✅ every US listing: the stand-in's list is Massive's within 1% (0 names apart of 13271), no name twice
- `03:25:44` ✅ every US listing: a name's type is the one Massive gives (0 differ [])
- `03:25:44` the envelope: keys ['count', 'next_url', 'request_id', 'results', 'stand_in', 'status']; a row's keys ['active', 'cik', 'composite_figi', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'share_class_figi', 'ticker', 'type']; stand_in {'source': 'polygon-bank tickers-stocks-active/latest', 'as_of': '2026-12-01', 'listed': 13271}; next_url host https://api.polygon.io/v3/reference/tickers?cursor=j
- `03:25:44` market=crypto: 625 rows on the first page, {'source': 'polygon-bank tickers-crypto/latest', 'as_of': '2026-10-26', 'listed': 625}
- `03:25:44` market=fx: 1000 rows on the first page, {'source': 'polygon-bank tickers-fx/latest', 'as_of': '2026-12-01', 'listed': 1203}
- `03:25:45` market=indices: 1000 rows on the first page, {'source': 'polygon-bank tickers-indices/latest', 'as_of': '2026-11-30', 'listed': 13475}
## 2. details

- `03:25:51` AAPL: ours cap 5103556996580.0 shares 14532182000 ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-29', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 344 ms) | Massive cap 5144392428000.0 shares 14532182000
- `03:25:51` MSFT: ours cap 3530858461693.92 shares 7426194552 ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-27', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 226 ms) | Massive cap 3618041985734.4 shares 7426194552
- `03:25:51` NVDA: ours cap 3783110490000.0 shares 24147000000 ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-27', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 189 ms) | Massive cap 3683624850000.0005 shares 24147000000
- `03:25:51` BRK.B: ours cap 1218879174356.76 shares 2124519233 ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-30', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 167 ms) | Massive cap 1219728982049.96 shares 2124519233
- `03:25:51` SPY: ours cap 780830060329.8 shares None ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-24', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 253 ms) | Massive cap None shares None
- `03:25:51` QQQ: ours cap 465824452500.0 shares None ({'source': 'polygon-bank ticker-details', 'as_of': '2026-11-23', 'market_cap': 'shares outstanding as banked x the close of 2026-12-01'}; 168 ms) | Massive cap None shares None
- `03:25:51` ✗ market cap: 9 names compared, median 2.04% apart, worst 7.22%
- `03:25:51` ✅ details carry every field Massive's do (missing: [])
## 3. related companies

- `03:25:52` AAPL: ours ['MSFT', 'GOOGL', 'AMZN', 'GOOG', 'NVDA', 'TSLA', 'META', 'NFLX', 'BRK.B', 'DIS'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-29'} | Massive ['MSFT', 'GOOGL', 'AMZN', 'GOOG', 'NVDA', 'TSLA', 'META', 'NFLX', 'BRK.B', 'DIS']
- `03:25:52` MSFT: ours ['GOOGL', 'GOOG', 'NVDA', 'AMZN', 'META', 'AAPL', 'TSLA', 'ORCL', 'CRM', 'AMD'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-25'} | Massive ['GOOGL', 'GOOG', 'NVDA', 'AMZN', 'META', 'AAPL', 'TSLA', 'ORCL', 'CRM', 'AMD']
- `03:25:53` NVDA: ours ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA', 'AVGO', 'INTC'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-25'} | Massive ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA', 'AVGO', 'INTC']
- `03:25:53` BRK.B: ours ['BRK.A', 'AAPL', 'BAC', 'KO', 'OXY', 'CVX', 'AXP', 'AMZN', 'GOOG', 'GOOGL'] {'source': 'polygon-bank related-companies', 'as_of': '2026-11-30'} | Massive ['BRK.A', 'AAPL', 'BAC', 'KO', 'OXY', 'CVX', 'AXP', 'AMZN', 'GOOG', 'GOOGL']
- `03:25:54` SPY: ours [] None | Massive []
- `03:25:54` QQQ: ours [] None | Massive []
- `03:25:54` ✅ related companies: 6 of 6 names agree with Massive's own list (three names of slack; the bank rewrites one every eleven days)
## 4. the whole-market coin and currency files

- `03:25:55` crypto 2026-12-01: ours 381 rows {'source': 'polygon-bank grouped-crypto', 'as_of': '2026-12-02'} (171 ms) | Massive 381 rows; on both 381, close within 0.5% on 380
- `03:25:55` ✅ crypto 2026-12-01: the kept file is Massive's file
- `03:25:55` crypto 2026-11-30: ours 384 rows {'source': 'polygon-bank grouped-crypto', 'as_of': '2026-12-01'} (222 ms) | Massive 384 rows; on both 384, close within 0.5% on 384
- `03:25:55` ✅ crypto 2026-11-30: the kept file is Massive's file
- `03:25:56` fx 2026-12-01: ours 1152 rows {'source': 'polygon-bank grouped-fx', 'as_of': '2026-12-02'} (248 ms) | Massive 1152 rows; on both 1152, close within 0.5% on 1152
- `03:25:56` ✅ fx 2026-12-01: the kept file is Massive's file
- `03:25:57` fx 2026-11-30: ours 1187 rows {'source': 'polygon-bank grouped-fx', 'as_of': '2026-12-01'} (241 ms) | Massive 1187 rows; on both 1187, close within 0.5% on 1187
- `03:25:57` ✅ fx 2026-11-30: the kept file is Massive's file
- `03:25:57` ✅ yesterday's whole-market coin file is kept: the 200-day engine has its newest day
## 5. dividends and splits

- `03:25:57` dividends of KO: NOT answered - no file of this ticker's whole history is on the shelf yet (data/warm/massive-standin/dividends/). The refusal stands; justhodl-corporate-actions keeps the artifact it has (fixed in this change)
- `03:25:57` splits of AAPL: NOT answered - no file of this ticker's whole history is on the shelf yet (data/warm/massive-standin/splits/). The refusal stands; justhodl-corporate-actions keeps the artifact it has (fixed in this change)
## 6. the engines' own loops, Massive switched off for this process only

- `03:25:57` ✅ the resilience engine's universe loop: 5678 common stocks and ADRs
- `03:25:58` ✅ the upside radar's not-a-common-stock set: 7972 names, SPY in it, AAPL not
- `03:25:58` ✅ details through the door: NVDA market cap 3783110490000.0, shares 24147000000
- `03:25:58` ✅ related companies through the door: ['GOOGL', 'MSFT', 'AMD', 'GOOG', 'META', 'AMZN', 'AAPL', 'TSLA']
- `03:25:58` ✅ the coin 200-day engine's day file through the door: 358 coins against the dollar, BTC (59626.54, 19911.37675254)
- `03:25:58` not answered -> HTTP 403 for https://api.polygon.io/v3/reference/dividends (the key is not in the error: True)
- `03:25:58` not answered -> HTTP 403 for https://api.polygon.io/v2/reference/news (the key is not in the error: True)
- `03:25:58` not answered -> HTTP 403 for https://api.polygon.io/v3/reference/tickers (the key is not in the error: True)
- `03:25:58` the stand-in's own count: {"asked": 27, "refused": 0, "stood_in": 70, "no_answer": 7, "errors": 0, "bars": 0, "grouped": 6, "snapshot": 0, "options": 0, "reference": 64}
- `03:25:58` ✅ no error inside the stand-in (0)
- `03:25:58` ✗ REHEARSAL NOT CLEAN: 1 finding(s)

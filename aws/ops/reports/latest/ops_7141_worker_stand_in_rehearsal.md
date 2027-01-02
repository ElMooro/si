# 7141 - the chart's proxy without Massive: the Worker's stand-in on the runner (read-only), 2026-12-02T02:17+00:00

**Status:** success  
**Duration:** 15.7s  
**Finished:** 2026-12-02T02:17:31+00:00  

## Data

| failed_checks |
|---|
| 0 |

## Log
- `02:17:17` ✅ nothing the stand-in returns carries the key or an address with one
- `02:17:17` time taken, ms: {'quotes': 157, 'day': 72, 'day_brk': 16, 'week': 35, 'month': 66, 'm1': 101, 'm5': 104, 'm10': 59, 'm15': 124, 'h1': 63, 'h4': 52, 'tail': 17, 'news': 21, 'dividends': 21, 'splits': 21, 'ticker': 18, 'ticker_etf': 16, 'related': 18, 'snapshot': 17, 'rsi': 68, 'sma': 46, 'ema': 51, 'macd': 52, 'short': 0}
- `02:17:17` ✅ no job threw: {}
## 1. quotes

- `02:17:17` ✅ every name asked is answered under its own spelling (['AAPL', 'BRK.B', 'GME', 'IBIT', 'JPM', 'MSFT', 'NVDA', 'PLTR', 'QQQ', 'SPY', 'TSLA', 'XOM']); a name FMP does not know is left out
- `02:17:18` AAPL - stand-in: day {"o": 350.935, "h": 351.72, "l": 348.45, "c": 351.19, "v": 38431177} prev {'c': 354} change -0.7938% stamp 2026-12-01T21:00:01+00:00 | Massive: day.c 351.19 min.c 351.64 prev 354
- `02:17:18` BRK.B - stand-in: day {"o": 572.92, "h": 577.73, "l": 572.92, "c": 574.46, "v": 3152618} prev {'c': 574.12} change 0.0592% stamp 2026-12-01T21:00:00+00:00 | Massive: day.c 573.72 min.c 567.57 prev 574.12
- `02:17:18` ✅ the session's price is Massive's day close within 0.3% (median apart 0.000%, worst 0.13%); the close before agrees on 12 of 12
## 2. bars

- `02:17:19` day: stand-in 275 bars 2025-10-28T04:00+00:00 .. 2026-12-01T05:00+00:00; Massive 275 bars 2025-10-28T04:00+00:00 .. 2026-12-01T05:00+00:00; on the same stamp 275; close within 0.2% on 275
- `02:17:19` ✅ day: the stand-in's bars sit on Massive's stamps and agree with them
- `02:17:21` day_brk: stand-in 41 bars 2026-10-05T04:00+00:00 .. 2026-12-01T05:00+00:00; Massive 41 bars 2026-10-05T04:00+00:00 .. 2026-12-01T05:00+00:00; on the same stamp 41; close within 0.2% on 41
- `02:17:21` ✅ day_brk: the stand-in's bars sit on Massive's stamps and agree with them
- `02:17:22` week: stand-in 58 bars 2025-10-27T00:00+00:00 .. 2026-11-30T00:00+00:00; Massive 58 bars 2025-10-26T04:00+00:00 .. 2026-11-29T05:00+00:00; on the same stamp 0; close within 0.2% on 0
- `02:17:24` m5: stand-in 978 bars 2026-11-12T14:30+00:00 .. 2026-12-01T20:55+00:00; Massive 2457 bars 2026-11-12T09:00+00:00 .. 2026-12-02T00:55+00:00; on the same stamp 978; close within 0.2% on 978
- `02:17:24` ✅ m5: the stand-in's bars sit on Massive's stamps and agree with them
- `02:17:25` m15: stand-in 534 bars 2026-11-02T14:30+00:00 .. 2026-12-01T20:45+00:00; Massive 1332 bars 2026-11-02T09:00+00:00 .. 2026-12-02T00:45+00:00; on the same stamp 534; close within 0.2% on 534
- `02:17:25` ✅ m15: the stand-in's bars sit on Massive's stamps and agree with them
- `02:17:27` h1: stand-in 431 bars 2026-09-03T13:30+00:00 .. 2026-12-01T20:30+00:00; Massive 935 bars 2026-09-03T08:00+00:00 .. 2026-11-25T15:00+00:00; on the same stamp 0; close within 0.2% on 0
- `02:17:27` month: 31 bars 2024-06-01T00:00+00:00 .. 2026-12-01T00:00+00:00 (fmp historical-price-eod)
- `02:17:27` ✅ month: bars, oldest first, none twice
- `02:17:27` m1: 989 bars 2026-11-27T14:30+00:00 .. 2026-12-01T20:59+00:00 (fmp historical-chart 1min)
- `02:17:27` ✅ m1: bars, oldest first, none twice
- `02:17:27` m10: 216 bars 2026-11-23T14:30+00:00 .. 2026-12-01T20:50+00:00 (fmp historical-chart 5min)
- `02:17:27` ✅ m10: bars, oldest first, none twice
- `02:17:27` h4: 247 bars 2026-06-05T13:30+00:00 .. 2026-12-01T18:30+00:00 (fmp historical-chart 4hour)
- `02:17:27` ✅ h4: bars, oldest first, none twice
- `02:17:27` 5-minute bars a session: {'2026-11-23': 78, '2026-11-24': 78, '2026-11-25': 78, '2026-11-27': 42, '2026-11-30': 78, '2026-12-01': 78}
## 3. the forming tail

- `02:17:27` tail: {"status": "OK", "ticker": "AAPL", "results": [{"t": 1796101200000, "o": 350.935, "h": 351.72, "l": 348.45, "c": 351.19, "v": 38431177}], "resultsCount": 1, "adjusted": true, "stand_in": {"source": "fmp batch-quote", "not_carried": ["vw", "n", "bars outside the regular session"]}}
- `02:17:27` the newest daily bar from FMP: {'t': 1796101200000, 'o': 350.99, 'h': 351.72, 'l': 348.45, 'c': 351.19, 'v': 36859562, 'at': '2026-12-01T05:00+00:00'}
## 4. what the chart's panels read

- `02:17:27` news: 20 rows; one: {"title": "5 of Warren Buffett's Greatest Stock Market Bets of All Time", "article_url": "https://www.marketbeat.com/articles/5-of-warren-buffetts-greatest-stock-market-bets-of-all-time/", "description": "On Dec. 1, Berkshire Hathaway NYSE: BRK.B announced the passing of its chairman emeritus at the age of 96, marking the end of
- `02:17:27` dividends: 20 rows; one: {"ticker": "AAPL", "cash_amount": 0.27, "currency": "USD", "dividend_type": "CD", "ex_dividend_date": "2026-11-12", "record_date": "2026-11-12", "pay_date": "2026-11-16", "declaration_date": "2026-11-02", "frequency": 4}
- `02:17:27` splits: 5 rows; one: {"ticker": "AAPL", "execution_date": "2020-08-31", "split_from": 1, "split_to": 4}
- `02:17:27` ticker: one object; one: {"ticker": "AAPL", "name": "Apple Inc.", "market": "stocks", "locale": "us", "active": true, "type": "CS", "currency_name": "usd", "primary_exchange": "NASDAQ", "description": "Apple Inc. is a global technology corporation that specializes in the conceptualization, production, and sale of a diverse suite of electronic devices. I
- `02:17:27` ticker_etf: one object; one: {"ticker": "SPY", "name": "State Street SPDR S&P 500 ETF", "market": "stocks", "locale": "us", "active": true, "type": "ETF", "currency_name": "usd", "primary_exchange": "AMEX", "description": "SPY is the best-recognized and oldest US listed ETF and typically tops rankings for largest AUM and greatest trading volume. The fund tr
- `02:17:27` related: 10 rows; one: {"ticker": "002241.SZ"}
- `02:17:27` snapshot: one object; one: {"ticker": "AAPL", "day": {"o": 350.935, "h": 351.72, "l": 348.45, "c": 351.19, "v": 38431177}, "updated": 1796158801000000000, "lastTrade": {"p": 351.19, "t": 1796158801000000000}, "prevDay": {"c": 354}, "todaysChange": -2.81, "todaysChangePerc": -0.7938}
- `02:17:27` rsi: 30 values; one: {"timestamp": 1796101200000, "value": 52.316388314641}
- `02:17:27` sma: 30 values; one: {"timestamp": 1796101200000, "value": 344.0775999999998}
- `02:17:27` ema: 30 values; one: {"timestamp": 1796101200000, "value": 350.4268041288112}
- `02:17:27` macd: 30 values; one: {"timestamp": 1796101200000, "value": 2.9571609315755722, "signal": 3.1333455209307974, "histogram": -0.17618458935522519}
- `02:17:27` short: no stand-in answer (expected: FMP has no short interest)
- `02:17:27` ✅ every panel FMP can fill is filled; short interest is not made up
- `02:17:27` ✅ no identifier and no logo address is passed on
- `02:17:28` RSI 14 - stand-in [('2026-12-01', 52.32), ('2026-11-30', 55.21), ('2026-11-27', 60.2)] | Massive [('2026-12-01', 52.41), ('2026-11-30', 55.32), ('2026-11-27', 60.33)]
- `02:17:29` SMA 50 - stand-in [('2026-12-01', 344.08), ('2026-11-30', 343.83), ('2026-11-27', 343.48)] | Massive [('2026-12-01', 344.08), ('2026-11-30', 343.83), ('2026-11-27', 343.48)]
- `02:17:31` newest headline times - stand-in ['2026-12-02T01:36:06Z', '2026-12-01T22:57:01Z', '2026-12-01T21:25:54Z'] | Massive ['2026-12-02T01:39:01Z', '2026-12-01T21:25:54Z', '2026-12-01T17:45:01Z'] (now 2026-12-02T02:17+00:00)
- `02:17:31` ✅ no headline is stamped in the future (FMP's news clock is read as New York's)
- `02:17:31` ✅ the rehearsal is clean

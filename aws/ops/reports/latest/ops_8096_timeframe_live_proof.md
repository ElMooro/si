## 1. data proxy: how far back each interval goes now

**Status:** success  
**Duration:** 773.6s  
**Finished:** 2026-12-16T07:08:07+00:00  

## Log
- `06:55:22` /ohlc?ticker=SPY&span=hour&mult=4&days=1500 -> 200 2199 bars 2022-11-07 14:30 -> 2026-12-15 21:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-28
- `06:55:28` /ohlc?ticker=SPY&span=hour&mult=1&days=730 -> 200 4039 bars 2024-12-16 14:30 -> 2026-12-16 00:00; src polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28
- `06:55:31` /ohlc?ticker=SPY&span=minute&mult=15&days=90 -> 200 3927 bars 2026-09-17 13:30 -> 2026-12-16 00:45; src polygon (warehouse empty) + fmp historical-chart 15min 2026-09-17 to 2026-09-28
- `06:55:32` /ohlc?ticker=SPY&span=minute&mult=5&days=30 -> 200 4576 bars 2026-11-16 09:00 -> 2026-12-16 00:55; src polygon (warehouse empty)
- `06:55:34` /ohlc?ticker=SPY&span=minute&mult=1&days=7 -> 200 6075 bars 2026-12-09 02:00 -> 2026-12-16 00:59; src polygon (warehouse empty)
- `06:55:38` /ohlc?ticker=NVDA&span=hour&mult=4&days=1500 -> 200 820 bars 2025-04-28 13:30 -> 2026-12-15 18:30; src polygon stand-in: fmp (warehouse empty)
- `06:55:57` /ohlc?ticker=BTC-USD&span=hour&mult=4&days=1500 -> 200 8581 bars 2023-01-16 04:00 -> 2026-12-16 04:00; src coinbase public market data + fmp historical-chart 1hour 2023-01-16 to 2026-11-2
- `06:55:59` /ohlc?ticker=BTCUSDT&span=hour&mult=4&days=1500 -> 200 keys ['ticker', 'span', 'mult', 'bars', 'count', 'source'], no bars, {"ticker": "BTCUSDT", "span": "hour", "mult": 4, "bars": [], "count": 0, "source": "polygon stand-in: fmp (warehouse empty)"}
- `06:56:04` /ohlc?ticker=BTC-USD&span=hour&mult=1&days=730 -> 200 17518 bars 2024-12-16 07:00 -> 2026-12-16 06:00; src coinbase public market data + fmp historical-chart 1hour 2024-12-16 to 2026-11-2
- `06:56:07` /ohlc?ticker=BTC-USD&span=minute&mult=15&days=90 -> 200 keys ['ticker', 'span', 'mult', 'bars', 'count', 'source', 'note'], no bars, {"ticker": "BTC-USD", "span": "minute", "mult": 15, "bars": [], "count": 0, "source": "crypto intraday unavailable", "note": "No same-coin venue answered just now; asked again on the next request."}
- `06:56:08` /ohlc?ticker=EURUSD&span=hour&mult=1&days=730 -> 200 keys ['ticker', 'span', 'mult', 'bars', 'count', 'source'], no bars, {"ticker": "EURUSD", "span": "hour", "mult": 1, "bars": [], "count": 0, "source": "polygon (warehouse empty)"}
- `06:56:09` /ohlc?ticker=EURUSD&span=hour&mult=4&days=1500 -> 200 keys ['ticker', 'span', 'mult', 'bars', 'count', 'source'], no bars, {"ticker": "EURUSD", "span": "hour", "mult": 4, "bars": [], "count": 0, "source": "polygon (warehouse empty)"}
## 2. wait for the new chart on the site

- `06:56:09` chart.html carries the new engine address: True (after 1 checks)
- `06:56:09` installing playwright
## 3. main chart on a desktop, every interval

- `06:56:28` SPY opened: True
- `06:56:33` {"sym": "SPY", "tf": "1m", "shown": "1m", "n": 6075, "first": "2026-12-09T02:00", "last": "2026-12-16T00:59", "src": "polygon (warehouse empty)"}
- `06:56:39` {"sym": "SPY", "tf": "3m", "shown": "3m", "n": 7560, "first": "2026-11-16T09:00", "last": "2026-12-16T00:57", "src": "polygon (warehouse empty)"}
- `06:56:45` {"sym": "SPY", "tf": "5m", "shown": "5m", "n": 4576, "first": "2026-11-16T09:00", "last": "2026-12-16T00:55", "src": "polygon (warehouse empty)"}
- `06:56:51` {"sym": "SPY", "tf": "15m", "shown": "15m", "n": 1626, "first": "2026-09-17T13:30", "last": "2026-12-15T20:45", "src": "polygon stand-in: fmp (warehouse empty)"}
- `06:56:57` {"sym": "SPY", "tf": "30m", "shown": "30m", "n": 1242, "first": "2026-06-22T13:30", "last": "2026-12-15T20:30", "src": "polygon stand-in: fmp (warehouse empty)"}
- `06:57:02` {"sym": "SPY", "tf": "45m", "shown": "45m", "n": 626, "first": "2026-09-08T13:30", "last": "2026-12-15T20:15", "src": "polygon stand-in: fmp (warehouse empty)"}
- `06:57:07` {"sym": "SPY", "tf": "1h", "shown": "1h", "n": 4039, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28"}
- `06:57:12` {"sym": "SPY", "tf": "2h", "shown": "2h", "n": 2269, "first": "2024-12-16T14:00", "last": "2026-12-15T23:00", "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28"}
- `06:57:17` {"sym": "SPY", "tf": "4h", "shown": "4h", "n": 2199, "first": "2022-11-07T14:30", "last": "2026-12-15T21:00", "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-28"}
- `06:57:29` {"sym": "SPY", "tf": "12h", "shown": "12h", "n": 1431, "first": "2021-06-28T12:00", "last": "2026-12-15T17:00", "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29"}
- `06:57:36` {"sym": "SPY", "tf": "1d", "shown": "1d", "n": 8525, "first": "1993-01-29T00:00", "last": "2026-12-15T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:40` {"sym": "SPY", "tf": "2d", "shown": "2d", "n": 5187, "first": "1993-01-28T00:00", "last": "2026-12-15T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:43` {"sym": "SPY", "tf": "3d", "shown": "3d", "n": 4053, "first": "1993-01-27T00:00", "last": "2026-12-15T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:47` {"sym": "SPY", "tf": "5d", "shown": "5d", "n": 2476, "first": "1993-01-25T00:00", "last": "2026-12-13T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:51` {"sym": "SPY", "tf": "1w", "shown": "1w", "n": 1769, "first": "1993-01-25T00:00", "last": "2026-12-14T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:55` {"sym": "SPY", "tf": "2w", "shown": "2w", "n": 885, "first": "1993-01-14T00:00", "last": "2026-12-03T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:57:58` {"sym": "SPY", "tf": "1M", "shown": "1M", "n": 408, "first": "1993-01-01T00:00", "last": "2026-12-01T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:58:02` {"sym": "SPY", "tf": "3M", "shown": "3M", "n": 136, "first": "1993-01-01T00:00", "last": "2026-10-01T00:00", "src": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `06:58:07` BTCUSD opened: True
- `06:58:52` {"sym": "BTCUSD", "tf": "1m", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `06:59:37` {"sym": "BTCUSD", "tf": "5m", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:00:22` {"sym": "BTCUSD", "tf": "15m", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:01:08` {"sym": "BTCUSD", "tf": "1h", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:01:53` {"sym": "BTCUSD", "tf": "4h", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:02:39` {"sym": "BTCUSD", "tf": "12h", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:02:44` {"sym": "BTCUSD", "tf": "1d", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:02:48` {"sym": "BTCUSD", "tf": "1w", "shown": "1w", "n": 640, "first": "2014-09-15T00:00", "last": "2026-12-14T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:02:54` EURUSD opened: True
- `07:03:00` {"sym": "EURUSD", "tf": "1m", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:03:45` {"sym": "EURUSD", "tf": "5m", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:04:31` {"sym": "EURUSD", "tf": "15m", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:05:16` {"sym": "EURUSD", "tf": "1h", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:06:01` {"sym": "EURUSD", "tf": "4h", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:06:46` {"sym": "EURUSD", "tf": "12h", "shown": "1m", "n": 7321, "first": "2026-12-09T05:00", "last": "2026-12-16T07:01", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:06:50` {"sym": "EURUSD", "tf": "1d", "shown": "1d", "n": 6670, "first": "2003-12-01T00:00", "last": "2026-12-16T00:00", "src": "polygon+yahoo"}
- `07:06:54` {"sym": "EURUSD", "tf": "1w", "shown": "1w", "n": 1203, "first": "2003-12-01T00:00", "last": "2026-12-14T00:00", "src": "polygon+yahoo"}
## 4. favourite time frames (desktop)

- `07:07:22` bar before: ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']
- `07:07:52` favourites check stopped: Page.click: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("#btn-tfmore")
    - locator resolved to <button class="drop" id="btn-tfmore" title="All intervals · star the ones you want on t
- `07:07:52` page errors: []
## 5. phone width (390 x 844)

- `07:07:55` SPY opened: True
- `07:08:06` 4h on a phone: n 2199 first 2022-11-07T14:30 last 2026-12-15T21:00
- `07:08:06` bar: ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M', '4h']; tfbar fits: [390, 390]
- `07:08:06` interval menu button on a phone: [343, 4, 23]
- `07:08:07` menu stars on a phone: 19
- `07:08:07` ✅ proof done

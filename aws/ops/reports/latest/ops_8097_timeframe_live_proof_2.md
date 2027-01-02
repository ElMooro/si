## 1. data proxy: how far back each interval goes now

**Status:** success  
**Duration:** 891.0s  
**Finished:** 2026-12-16T07:43:14+00:00  

## Log
- `07:28:28` /ohlc?ticker=NVDA&span=hour&mult=4&days=1500 -> 200 2190 bars 2022-11-07 14:30 -> 2026-12-15 21:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-10-01
- `07:28:39` /ohlc?ticker=BTC-USD&span=hour&mult=4&days=1500 -> 200 8731 bars 2022-12-22 04:00 -> 2026-12-16 04:00; src coinbase public market data + fmp historical-chart 1hour 2022-12-22 to 2026-10-2
- `07:28:41` /ohlc?ticker=BTCUSDT&span=hour&mult=4&days=1500 -> 200 keys ['ticker', 'span', 'mult', 'bars', 'count', 'source'], no bars, {"ticker": "BTCUSDT", "span": "hour", "mult": 4, "bars": [], "count": 0, "source": "polygon stand-in: fmp (warehouse empty)"}
- `07:28:43` /ohlc?ticker=BTC-USD&span=hour&mult=1&days=730 -> 200 17519 bars 2024-12-16 08:00 -> 2026-12-16 07:00; src coinbase public market data + fmp historical-chart 1hour 2024-12-16 to 2026-10-2
- `07:28:46` /ohlc?ticker=BTC-USD&span=minute&mult=15&days=90 -> 200 8636 bars 2026-09-17 07:30 -> 2026-12-16 07:15; src coinbase public market data + fmp historical-chart 15min 2026-09-17 to 2026-12-0
- `07:28:52` /ohlc?ticker=EURUSD&span=hour&mult=1&days=730 -> 200 12349 bars 2024-12-16 05:00 -> 2026-12-16 07:00; src polygon stand-in: fmp (warehouse empty)
- `07:28:58` /ohlc?ticker=EURUSD&span=hour&mult=4&days=1500 -> 200 6400 bars 2022-11-07 05:00 -> 2026-12-16 05:00; src polygon stand-in: fmp (warehouse empty)
## 2. wait for the new chart on the site

- `07:35:59` chart.html carries the new engine address: True (after 15 checks)
- `07:35:59` installing playwright
## 3. main chart on a desktop, every interval

- `07:36:31` SPY opened: True
- `07:36:39` {"sym": "SPY", "tf": "15m", "shown": "15m", "n": 3927, "first": "2026-09-17T13:30", "last": "2026-12-16T00:45", "src": "polygon (warehouse empty) + fmp historical-chart 15min 2026-09-17 to 2026-09-28"}
- `07:37:25` {"sym": "SPY", "tf": "1h", "shown": "1h", "n": 4039, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28"}
- `07:38:12` {"sym": "SPY", "tf": "4h", "shown": "1h", "n": 4039, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28"}
- `07:38:13` NVDA opened: True
- `07:38:37` {"sym": "NVDA", "tf": "1h", "shown": "1h", "n": 4012, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-10-01"}
- `07:39:22` {"sym": "NVDA", "tf": "4h", "shown": "4h", "n": 2190, "first": "2022-11-07T14:30", "last": "2026-12-15T21:00", "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-10-01"}
- `07:39:25` BTCUSD opened: True
- `07:39:38` {"sym": "BTCUSD", "tf": "1m", "shown": "1m", "n": 10080, "first": "2026-12-09T07:40", "last": "2026-12-16T07:39", "src": "coinbase public market data + fmp historical-chart 1min 2026-12-09 to 2026-12-16"}
- `07:39:45` {"sym": "BTCUSD", "tf": "5m", "shown": "5m", "n": 8640, "first": "2026-11-16T07:40", "last": "2026-12-16T07:35", "src": "coinbase public market data + fmp historical-chart 5min 2026-11-16 to 2026-12-13"}
- `07:39:52` {"sym": "BTCUSD", "tf": "15m", "shown": "15m", "n": 8636, "first": "2026-09-17T07:45", "last": "2026-12-16T07:30", "src": "coinbase public market data + fmp historical-chart 15min 2026-09-17 to 2026-12-06"}
- `07:40:09` {"sym": "BTCUSD", "tf": "1h", "shown": "1h", "n": 17519, "first": "2024-12-16T08:00", "last": "2026-12-16T07:00", "src": "coinbase public market data + fmp historical-chart 1hour 2024-12-16 to 2026-10-27"}
- `07:40:18` {"sym": "BTCUSD", "tf": "4h", "shown": "4h", "n": 8731, "first": "2022-12-22T04:00", "last": "2026-12-16T04:00", "src": "coinbase public market data + fmp historical-chart 1hour 2022-12-22 to 2026-10-27"}
- `07:40:34` {"sym": "BTCUSD", "tf": "12h", "shown": "12h", "n": 150, "first": "2026-10-02T12:00", "last": "2026-12-16T00:00", "src": "coinbase public market data"}
- `07:40:39` {"sym": "BTCUSD", "tf": "1d", "shown": "1d", "n": 4466, "first": "2014-09-17T00:00", "last": "2026-12-16T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:40:43` {"sym": "BTCUSD", "tf": "1w", "shown": "1w", "n": 640, "first": "2014-09-15T00:00", "last": "2026-12-14T00:00", "src": "data/warm/katlin/crypto-bars/BTC.json.gz"}
- `07:40:44` BTC-USD opened: True
- `07:40:49` {"sym": "BTC-USD", "tf": "15m", "shown": "15m", "n": 8636, "first": "2026-09-17T07:45", "last": "2026-12-16T07:30", "src": "coinbase public market data + fmp historical-chart 15min 2026-09-17 to 2026-12-06"}
- `07:40:53` {"sym": "BTC-USD", "tf": "4h", "shown": "4h", "n": 8731, "first": "2022-12-22T04:00", "last": "2026-12-16T04:00", "src": "coinbase public market data + fmp historical-chart 1hour 2022-12-22 to 2026-10-27"}
- `07:40:58` EURUSD opened: True
- `07:41:06` {"sym": "EURUSD", "tf": "1m", "shown": "1m", "n": 7359, "first": "2026-12-09T05:00", "last": "2026-12-16T07:39", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:12` {"sym": "EURUSD", "tf": "5m", "shown": "5m", "n": 6364, "first": "2026-11-16T05:00", "last": "2026-12-16T07:35", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:18` {"sym": "EURUSD", "tf": "15m", "shown": "15m", "n": 6142, "first": "2026-09-17T04:00", "last": "2026-12-16T07:30", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:28` {"sym": "EURUSD", "tf": "1h", "shown": "1h", "n": 12349, "first": "2024-12-16T05:00", "last": "2026-12-16T07:00", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:37` {"sym": "EURUSD", "tf": "4h", "shown": "4h", "n": 6400, "first": "2022-11-07T05:00", "last": "2026-12-16T05:00", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:44` {"sym": "EURUSD", "tf": "12h", "shown": "12h", "n": 2732, "first": "2021-09-14T00:00", "last": "2026-12-16T00:00", "src": "polygon stand-in: fmp (warehouse empty)"}
- `07:41:49` {"sym": "EURUSD", "tf": "1d", "shown": "1d", "n": 6670, "first": "2003-12-01T00:00", "last": "2026-12-16T00:00", "src": "polygon+yahoo"}
- `07:41:52` {"sym": "EURUSD", "tf": "1w", "shown": "1w", "n": 1203, "first": "2003-12-01T00:00", "last": "2026-12-14T00:00", "src": "polygon+yahoo"}
## 4. favourite time frames (desktop)

- `07:42:03` bar before: ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']
- `07:42:03` the button: {"btn": [309, -98, 23, 34], "bar": [-102, 52, 51, 51, 0], "on_top": null, "hit": false, "display": "block", "visibility": "visible"}
- `07:42:09` real click on #btn-tfmore refused (Page.click: Timeout 6000ms exceeded.); clicking it from the page
- `07:42:10` menu rows: 19 stars, filled ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']
- `07:42:11` after starring 4h: bar ['1m', '5m', '15m', '1h', '4h', '1d', '1w', '1M', '3M'], stored ["1m","5m","15m","1h","4h","1d","1w","1M","3M"]
- `07:42:11` after unstarring 5m: bar ['1m', '15m', '1h', '4h', '1d', '1w', '1M', '3M']
- `07:42:16` after reload: bar ['1m', '15m', '1h', '4h', '1d', '1w', '1M', '3M']
- `07:42:22` real click on #btn-tfmore refused (Page.click: Timeout 6000ms exceeded.); clicking it from the page
- `07:42:25` picked 2h from the menu (not starred): bar ['1m', '15m', '1h', '4h', '1d', '1w', '1M', '3M', '2h'], interval {'sym': 'SPY', 'tf': '1d', 'src': 'data/warm/tv-bars/universe/US__SPY.json.gz'}
- `07:42:25` page errors: []
## 5. phone width (390 x 844)

- `07:42:28` SPY opened: True
- `07:43:14` 4h on a phone: n 8525 first 1993-01-29T00:00 last 2026-12-15T00:00
- `07:43:14` bar: ['1m', '5m', '15m', '1h', '1d', '1w', '1M', '3M']; tfbar fits: [390, 390]
- `07:43:14` interval menu button on a phone: [309, 4, 23]
- `07:43:14` menu stars on a phone: 19
- `07:43:14` ✅ proof done

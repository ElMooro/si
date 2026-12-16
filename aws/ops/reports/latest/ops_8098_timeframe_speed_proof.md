## 1. data proxy: time to answer (first ask, then again)

**Status:** success  
**Duration:** 251.1s  
**Finished:** 2026-12-16T08:01:38+00:00  

## Log
- `07:57:29` /ohlc?ticker=AAPL&span=hour&mult=4&days=1500 -> 200 in 2.5 s: 2211 bars 2022-11-07 14:30 -> 2026-12-15 21:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-21
- `07:57:29` /ohlc?ticker=AAPL&span=hour&mult=4&days=1500 -> 200 in 0.1 s: 2211 bars 2022-11-07 14:30 -> 2026-12-15 21:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-21
- `07:57:32` /ohlc?ticker=MSFT&span=hour&mult=1&days=730 -> 200 in 2.7 s: 4112 bars 2024-12-16 14:30 -> 2026-12-16 00:00; src polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-16
- `07:57:36` /ohlc?ticker=QQQ&span=hour&mult=12&days=2000 -> 200 in 3.3 s: 1425 bars 2021-07-01 12:00 -> 2026-12-15 17:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2021-07-01 to 2026-10-01
- `07:57:42` /ohlc?ticker=BTC-USD&span=hour&mult=12&days=2000 -> 200 in 6.0 s: 150 bars 2026-10-02 12:00 -> 2026-12-16 00:00; src coinbase public market data
- `07:57:49` /ohlc?ticker=ETH-USD&span=hour&mult=4&days=1500 -> 200 in 7.9 s: 8731 bars 2022-12-22 04:00 -> 2026-12-16 04:00; src coinbase public market data + fmp historical-chart 1hour 2022-12-22 to 2026-10-2
- `07:57:52` /ohlc?ticker=GBPJPY&span=hour&mult=4&days=1500 -> 200 in 2.2 s: 6379 bars 2022-11-07 05:00 -> 2026-12-16 05:00; src polygon stand-in: fmp (warehouse empty)
- `07:57:52` installing playwright
## 2. main chart, desktop: a cold 4h, 1h and 12h

- `07:58:08` TSLA opened: True
- `07:58:12` {"sym": "TSLA", "tf": "4h", "shown": "4h", "n": 2194, "first": "2022-11-07T14:30", "last": "2026-12-15T21:00", "seconds": 4.1, "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-30"}
- `07:58:15` {"sym": "TSLA", "tf": "1h", "shown": "1h", "n": 4022, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "seconds": 3.0, "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-30"}
- `07:59:45` {"sym": "TSLA", "tf": "12h", "shown": "1h", "n": 4022, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "seconds": 90.3, "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-30"}
- `07:59:47` SPY opened: True
- `07:59:51` {"sym": "SPY", "tf": "4h", "shown": "4h", "n": 2199, "first": "2022-11-07T14:30", "last": "2026-12-15T21:00", "seconds": 3.7, "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-09-28"}
- `07:59:54` {"sym": "SPY", "tf": "1h", "shown": "1h", "n": 3492, "first": "2024-12-16T14:30", "last": "2026-12-15T20:30", "seconds": 3.3, "src": "polygon stand-in: fmp (warehouse empty)"}
- `08:01:25` {"sym": "SPY", "tf": "12h", "shown": "1h", "n": 4039, "first": "2024-12-16T14:30", "last": "2026-12-16T00:00", "seconds": 90.9, "src": "polygon (warehouse empty) + fmp historical-chart 1hour 2024-12-16 to 2026-09-28"}
## 3. the Interval menu on a desktop, the way a person opens it

- `08:01:28` arrow before pointing at the top: [309, -98]
- `08:01:29` arrow after pointing at the top: [309, 4]
- `08:01:30` real click opened the menu: 19 stars
- `08:01:31` after a real click on 12h's star: bar ['1m', '5m', '15m', '1h', '12h', '1d', '1w', '1M', '3M']
## 4. phone width: a 4h view

- `08:01:33` QQQ opened: True
- `08:01:38` {"sym": "QQQ", "tf": "4h", "shown": "4h", "n": 2191, "first": "2022-11-07T14:30", "last": "2026-12-15T21:00", "seconds": 5.3, "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2022-11-07 to 2026-10-01"}
- `08:01:38` ✅ proof done

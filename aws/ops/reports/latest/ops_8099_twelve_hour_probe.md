## 1. data proxy from here

**Status:** success  
**Duration:** 24.9s  
**Finished:** 2026-12-16T08:03:54+00:00  

## Log
- `08:03:31` /ohlc?ticker=SPY&span=hour&mult=12&days=2000 -> 200 in 1.9 s: 1431 bars 2021-06-28 12:00 -> 2026-12-15 17:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29
- `08:03:31` /ohlc?ticker=SPY&span=hour&mult=12&days=2000 -> 200 in 0.1 s: 1431 bars 2021-06-28 12:00 -> 2026-12-15 17:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29
- `08:03:33` /ohlc?ticker=TSLA&span=hour&mult=12&days=2000 -> 200 in 1.8 s: 1427 bars 2021-06-30 12:00 -> 2026-12-15 17:00; src polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-30 to 2026-09-30
- `08:03:33` installing playwright
## 2. in the chart: the browser's own fetch, then the engine's loader

- `08:03:44` {"status": 200, "ms": 4398, "n": 1431, "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29"}
- `08:03:48` {"ms": 524, "n": 1431, "first": 1624881600, "last": 1797354000}
## 3. switching the view to 12h, with every request

- `08:03:53` 12h shown after 1 s: {"ev": {"sym": "SPY", "tf": "12h", "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29"}, "n": 1431, "first": "2021-06-28T12:00", "last": "2026-12-15T17:00", "src": "polygon (warehouse empty) + fmp historical-chart 4hour 2021-06-28 to 2026-09-29"}
- `08:03:54` tf in the engine: 12h
- `08:03:54` console error: Failed to load resource: the server responded with a status of 404 ()
- `08:03:54` console error: Failed to load resource: the server responded with a status of 404 ()
- `08:03:54` console error: Failed to load resource: the server responded with a status of 404 ()
- `08:03:54` response 200 https://justhodl-data-proxy.raafouis.workers.dev/ohlc?ticker=SPY
- `08:03:54` ✅ probe done

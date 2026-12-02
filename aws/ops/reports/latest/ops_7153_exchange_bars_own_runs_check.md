# 7153 - the coin and cross bank running by itself, 2026-12-02T13:25+00:00 (read-only)

**Status:** success  
**Duration:** 5.3s  
**Finished:** 2026-12-02T13:25:51+00:00  

## Log
## 1. the code and the schedule

- `13:25:46` ✅ the function holds the repo's 2 modules, byte for byte (512 MB, 240 s, state Active)
- `13:25:47` ✅ the schedule: ENABLED, cron(20 0 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `13:25:49` runs in all: 1 (the first light by hand + 0 of its own): [('12-02 00:25', 16.1, 104)]
- `13:25:49`    12-02 00:25 [exchange-bars] {"version": "1.0.0", "dry_run": false, "fmp_requests": 29, "seconds": 16.0, "written": ["AUDJPY", "BTCUSD", "DOGEUSD", "ETHUSD", "EURJPY", "LINKUSD", "NZDJPY", "PEPEUSD", "SOLUSD", "XRPUSD"], "not": []}
- `13:25:49` no own run is due yet: the first is 2026-12-03 00:20 UTC
- `13:25:49` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `13:25:50` manifest: version 1.0.0, generated 2026-12-02T00:24:48+00:00, source fmp:historical-price-eod/full, last run {'fmp_requests': 29, 'seconds': 16.0}
- `13:25:50` kept here: {'AUDJPY': ('2026-12-01', 3195, '+3195'), 'BTCUSD': ('2026-12-01', 4353, '+4353'), 'DOGEUSD': ('2026-12-01', 3472, '+3472'), 'ETHUSD': ('2026-12-01', 4134, '+4134'), 'EURJPY': ('2026-12-01', 3196, '+3196'), 'LINKUSD': ('2026-12-01', 3361, '+3361'), 'NZDJPY': ('2026-12-01', 3194, '+3194'), 'PEPEUSD': ('2026-12-01', 1323, '+1323'), 'SOLUSD': ('2026-12-01', 2427, '+2427'), 'XRPUSD': ('2026-12-01', 3612, '+3612')}
- `13:25:50` left to the price bank (it keeps them fresh): {'AVAXUSD': '2026-12-01', 'ADAUSD': '2026-12-01'}
- `13:25:50` ✅ no symbol was refused, unread or left waiting: {}
- `13:25:50`    AUDJPY: 3195 days, 2015-01-01 .. 2026-12-01; newest row {'date': '2026-12-01', 'open': 106.448, 'high': 106.58708, 'low': 106.387, 'close': 106.496, 'volume': 352714.0}
- `13:25:50` ✅ AUDJPY: newest first, no day twice, no day still running
- `13:25:50`    BTCUSD: 4353 days, 2015-01-01 .. 2026-12-01; newest row {'date': '2026-12-01', 'open': 59542.008, 'high': 61414.047, 'low': 59228.426, 'close': 59565.43, 'volume': 11711813184.0}
- `13:25:50` ✅ BTCUSD: newest first, no day twice, no day still running
- `13:25:51`    DOGEUSD: 3472 days, 2017-05-31 .. 2026-12-01; newest row {'date': '2026-12-01', 'open': 0.05926718, 'high': 0.06048251, 'low': 0.05820944, 'close': 0.058751, 'volume': 219312300.0}
- `13:25:51` ✅ DOGEUSD: newest first, no day twice, no day still running
- `13:25:51` ✅ clean

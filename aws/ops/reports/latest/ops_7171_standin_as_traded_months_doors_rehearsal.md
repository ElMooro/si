# 7171 - stand-in 1.2.0: bars as traded, months, coin volume, the doors (read-only), 2026-12-02T17:45+00:00

**Status:** failure  
**Duration:** 38.1s  
**Finished:** 2026-12-02T17:46:26+00:00  

## Log
- `17:45:48` ✅ the module on the runner is stand-in 1.2.0
## 1. bars as traded (adjusted=false), one day, the way corporate-actions asks

- `17:45:49`    NVDA  2024-06-07  as traded close 1208.88 (Massive) / 1208.9 (ours) | adjusted close 120.888 | volume 41226320.0 / 41238600.0 | from fmp-price-bank+forming-bar x splits
- `17:45:52`    WMT   2024-02-23  as traded close 175.56 (Massive) / 175.56 (ours) | adjusted close 58.52 | volume 24788589.0 / 24788613.67 | from fmp-price-bank+forming-bar x splits
- `17:45:54`    CMG   2024-06-25  as traded close 3283.04 (Massive) / 3283.0 (ours) | adjusted close 65.6608 | volume 481061 / 481100.0 | from fmp-price-bank+forming-bar x splits
- `17:45:57`    AVGO  2024-07-12  as traded close 1700.67 (Massive) / 1700.7 (ours) | adjusted close 170.067 | volume 3045300.0 / 3045300.0 | from fmp-price-bank+forming-bar x splits
- `17:46:00`    NFLX  2025-11-14  as traded close 1112.17 (Massive) / 1112.2 (ours) | adjusted close 111.217 | volume 4760703.0 / 4738200.0 | from fmp-price-bank+forming-bar x splits
- `17:46:02`    AAPL  2026-08-07  as traded close 313.33 (Massive) / 313.33 (ours) | adjusted close 313.33 | volume 34437191.007859 / 34437200 | from fmp-price-bank+forming-bar x splits
- `17:46:05`    KO    2026-09-11  as traded close 88.29 (Massive) / 88.29 (ours) | adjusted close 88.29 | volume 9990959.38426 / 9990959 | from fmp-price-bank+forming-bar x splits
- `17:46:07`    MSFT  2026-11-18  as traded close 508.29 (Massive) / 508.29 (ours) | adjusted close 508.29 | volume 22050085.127319 / 22050100 | from fmp-price-bank+forming-bar x splits
- `17:46:10`    NVDA  2023-06-01  as traded close 397.7 (Massive) / 397.7 (ours) | adjusted close 39.77 | volume 63587095.0 / 63587300.0 | from fmp-price-bank+forming-bar x splits
- `17:46:13`    SPY   2026-09-17  as traded close 762.6 (Massive) / 762.6 (ours) | adjusted close 762.6 | volume 49652754.815245 / 49652800 | from fmp-price-bank+forming-bar x splits
- `17:46:14` ✅ KO 2026-09-12: Massive holds no bar; ours is an empty answer too (0 rows)
- `17:46:14` ✅ as traded: 10 of 10 days equal Massive's own (close and open within 0.2%, volume within 3%); 0 days are older than the plan keeps
## 2. monthly bars: the daily report's all-time-high request, and a window inside two months

- `17:46:15`    SPY    months: Massive 61 (from 2021-12), ours 241 (from 2006-12), on the same stamp 60 | finished months equal: prices 59/59, volume 59/59
- `17:46:15`           all-time high: Massive 781.62 in 2026-10 | ours 781.62 in 2026-10
- `17:46:15` ✅ SPY: our months sit on Massive's stamps and 59 of 59 finished months have its prices
- `17:46:15` ✅ SPY: the all-time high is the same (or ours looks further back)
- `17:46:16`    AAPL   months: Massive 61 (from 2021-12), ours 241 (from 2006-12), on the same stamp 60 | finished months equal: prices 59/59, volume 59/59
- `17:46:16`           all-time high: Massive 360.83 in 2026-11 | ours 360.83 in 2026-11
- `17:46:16` ✅ AAPL: our months sit on Massive's stamps and 59 of 59 finished months have its prices
- `17:46:16` ✅ AAPL: the all-time high is the same (or ours looks further back)
- `17:46:18`    NVDA   months: Massive 61 (from 2021-12), ours 241 (from 2006-12), on the same stamp 60 | finished months equal: prices 58/59, volume 59/59
- `17:46:18`           all-time high: Massive 243.37 in 2026-10 | ours 243.37 in 2026-10
- `17:46:18` ✅ NVDA: our months sit on Massive's stamps and 58 of 59 finished months have its prices
- `17:46:18` ✅ NVDA: the all-time high is the same (or ours looks further back)
- `17:46:20`    I:SPX  Massive: HTTP 403 | ours: 241 months
- `17:46:20`    a window 2026-08-15 .. 2026-10-15: Massive's months ['2026-08-01 04:00', '2026-09-01 04:00'] | ours ['2026-08-01 04:00', '2026-09-01 04:00', '2026-10-01 04:00']
- `17:46:20` ✗ a window that starts and ends inside a month gives the same months as Massive's
## 3. a coin's volume is coins

- `17:46:22`    X:BTCUSD  days on the same stamp 8 of 8 | closes within 1%: 8 | our coins traded / Massive's: median 28.07 (worldwide against Massive's venues)
- `17:46:22` ✅ X:BTCUSD: the volume is in coins (ours is 28.07x Massive's count, not tens of thousands of times)
- `17:46:23`    X:ETHUSD  days on the same stamp 8 of 8 | closes within 1%: 8 | our coins traded / Massive's: median 33.12 (worldwide against Massive's venues)
- `17:46:23` ✅ X:ETHUSD: the volume is in coins (ours is 33.12x Massive's count, not tens of thousands of times)
- `17:46:25`    X:SOLUSD  days on the same stamp 8 of 8 | closes within 1%: 8 | our coins traded / Massive's: median 22.54 (worldwide against Massive's venues)
- `17:46:25` ✅ X:SOLUSD: the volume is in coins (ours is 22.54x Massive's count, not tens of thousands of times)
## 4. the six doors, with Massive switched off for this process only

- `17:46:25`    justhodl-accumulation-radar    handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: ANSWERED
- `17:46:25` ✅ justhodl-accumulation-radar: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine
- `17:46:25`    justhodl-ai-chat               handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: ANSWERED
- `17:46:25` ✅ justhodl-ai-chat: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine
- `17:46:25`    justhodl-daily-report-v3       handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: left to Massive (HTTP 403)
- `17:46:25` ✅ justhodl-daily-report-v3: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine; its evidence request went to Massive and came back refused, untouched
- `17:46:25`    justhodl-stock-analyzer        handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: ANSWERED
- `17:46:25` ✅ justhodl-stock-analyzer: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine
- `17:46:25`    justhodl-symbol-dictionary     handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: ANSWERED
- `17:46:25` ✅ justhodl-symbol-dictionary: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine
- `17:46:26`    justhodl-tape-reader           handler massive_door.lambda_handler | previous close 1, a year of days 250, the whole market 12652, one snapshot yes, details yes | a request with its own Authorization header: ANSWERED
- `17:46:26` ✅ justhodl-tape-reader: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine
- `17:46:26` Massive was asked 29 small questions; no function was invoked; nothing was written
- `17:46:26` ✗ 1 checks failed

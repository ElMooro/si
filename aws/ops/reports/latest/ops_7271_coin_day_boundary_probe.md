# ops 7271 - when a coin's day is finished at FMP (read only), 2026-12-07 06:25 UTC

**Status:** success  
**Duration:** 2.1s  
**Finished:** 2026-12-07T06:25:06+00:00  

## Log
## 2. Massive's own day files

- `06:25:04` Massive's own file of 2026-12-06: not kept (NoSuchKey)
- `06:25:05` Massive's own file of 2026-12-05 (kept 12-06 11:20 UTC): BTC close 43021.46, 108642 coins = $4.67bn; row stamp 12-05 23:59:59
- `06:25:05` Massive's own file of 2026-12-04 (kept 12-06 11:44 UTC): BTC close 45429.12, 107766 coins = $4.90bn; row stamp 12-04 23:59:59
- `06:25:05` Massive's own file of 2026-12-03 (kept 12-05 13:44 UTC): BTC close 52752.73, 116422 coins = $6.14bn; row stamp 12-03 23:59:59
## 1. FMP's daily rows beside its hourly bars

- `06:25:05` FMP's quotes now: BTCUSD price 48018.49 volume $4.39bn (day low 45856.258 high 48192.86, previous close 46394.645, stamp 12-07 06:25); ETHUSD price 1488.17 volume $1.46bn (day low 1416.4012 high 1493.72, previous close 1431.0459, stamp 12-07 06:25); SOLUSD price 61.862 volume $0.41bn (day low 60.44548 high 62.149, previous close 61.24894, stamp 12-07 06:25)
- `06:25:05` BTCUSD light rows now: 2026-12-03 price 52786.49 vol $137.90bn; 2026-12-04 price 45408.55 vol $95.89bn; 2026-12-05 price 43031.58 vol $84.40bn; 2026-12-06 price 46378.42 vol $17.51bn; 2026-12-07 price 48047.25 vol $4.29bn
- `06:25:05` BTCUSD daily at FMP now: 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46378.42 vol $17.51bn; 2026-12-07 close 48047.25 vol $4.29bn
- `06:25:05` BTCUSD hourly at FMP: 98 bars 2026-12-03 00:00:00 .. 2026-12-07 01:00:00; a bar: {"date": "2026-12-07 01:00:00", "open": 47787.08, "low": 47768.88, "high": 48192.86, "close": 48030.79, "volume": 415764056}
- `06:25:05`     BTCUSD 2026-12-06 (the day just over): daily row 17.51bn dollars, close 46378.42; its 24 hourly bars add up to 41.23bn -> the row is 0.42 of its hours; last hourly close 46378.42
- `06:25:05`     BTCUSD 2026-12-04: daily close 45408.55; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 45408.55, 24 bars; hourly volume in it 7.8e+10 vs daily volume 9.59e+10); runners-up start [4, 2, -6]
- `06:25:05`     BTCUSD 2026-12-05: daily close 43031.58; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 43031.58, 24 bars; hourly volume in it 6.85e+10 vs daily volume 8.44e+10); runners-up start [-4, -9, -8]
- `06:25:05`     BTCUSD 2026-12-06: daily close 46378.42; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 46378.42, 24 bars; hourly volume in it 4.12e+10 vs daily volume 1.75e+10); runners-up start [-11, -7, -3]
- `06:25:05`     BTCUSD 2026-12-03: FMP close 52786.49 / Massive close 52752.73 = 1.0006; FMP dollars / Massive dollars = 22.45
- `06:25:05`     BTCUSD 2026-12-04: FMP close 45408.55 / Massive close 45429.12 = 0.9995; FMP dollars / Massive dollars = 19.59
- `06:25:05`     BTCUSD 2026-12-05: FMP close 43031.58 / Massive close 43021.46 = 1.0002; FMP dollars / Massive dollars = 18.06
- `06:25:05` ETHUSD daily at FMP now: 2026-12-03 close 1612.41 vol $34.28bn; 2026-12-04 close 1412.09 vol $31.20bn; 2026-12-05 close 1328.18 vol $35.36bn; 2026-12-06 close 1430.46 vol $6.14bn; 2026-12-07 close 1488.92 vol $1.44bn
- `06:25:05` ETHUSD hourly at FMP: 98 bars 2026-12-03 00:00:00 .. 2026-12-07 01:00:00; a bar: {"date": "2026-12-07 01:00:00", "open": 1484.25, "low": 1483.86, "high": 1492.66, "close": 1488.43, "volume": 85091737}
- `06:25:05`     ETHUSD 2026-12-06 (the day just over): daily row 6.14bn dollars, close 1430.46; its 24 hourly bars add up to 19.91bn -> the row is 0.31 of its hours; last hourly close 1430.5
- `06:25:05`     ETHUSD 2026-12-04: daily close 1412.09; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1412.09, 24 bars; hourly volume in it 3.28e+10 vs daily volume 3.12e+10); runners-up start [3, 4, -6]
- `06:25:05`     ETHUSD 2026-12-05: daily close 1328.18; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1328.18, 24 bars; hourly volume in it 3.57e+10 vs daily volume 3.54e+10); runners-up start [-10, -4, -6]
- `06:25:05`     ETHUSD 2026-12-06: daily close 1430.46; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1430.5, 24 bars; hourly volume in it 1.99e+10 vs daily volume 6.14e+09); runners-up start [-4, -6, -11]
- `06:25:05`     ETHUSD 2026-12-03: FMP close 1612.41 / Massive close 1611.55 = 1.0005; FMP dollars / Massive dollars = 25.63
- `06:25:05`     ETHUSD 2026-12-04: FMP close 1412.09 / Massive close 1416.9 = 0.9966; FMP dollars / Massive dollars = 22.79
- `06:25:05`     ETHUSD 2026-12-05: FMP close 1328.18 / Massive close 1328.01 = 1.0001; FMP dollars / Massive dollars = 27.20
## 3. what the stand-in hands out now for the newest days

- `06:25:05`     BTC   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.89; 12-04 close 0.9995 vol x0.77; 12-05 close 1 vol x0.71 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:05`     ETH   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.93; 12-04 close 0.9966 vol x0.83; 12-05 close 1 vol x0.99 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     SOL   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.10; 12-04 close 0.9998 vol x1.22; 12-05 close 0.9999 vol x1.00 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     XRP   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.05; 12-04 close 0.9995 vol x1.02; 12-05 close 1 vol x0.93 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     DOGE  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.13; 12-04 close 0.9997 vol x1.20; 12-05 close 1 vol x1.27 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     ADA   stand-in over Massive's own, day by day: 12-03 close 1 vol x0.96; 12-04 close 0.9984 vol x0.94 | {"source": "fmp-price-bank", "newest": "2026-12-04", "not_carried": ["vw", "n"], "withheld": "2026-12-05 and later: not a finished day at the source when its fi
- `06:25:06`     AVAX  stand-in over Massive's own, day by day: 12-03 close 1 vol x0.99; 12-04 close 0.9995 vol x1.00 | {"source": "fmp-price-bank", "newest": "2026-12-04", "not_carried": ["vw", "n"], "withheld": "2026-12-05 and later: not a finished day at the source when its fi
- `06:25:06`     LINK  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.91; 12-04 close 0.9861 vol x0.92; 12-05 close 0.9999 vol x0.78 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     LTC   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.10; 12-04 close 0.9985 vol x1.17; 12-05 close 0.9996 vol x1.39 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `06:25:06`     SUI   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.66; 12-04 close 0.9996 vol x0.94; 12-05 close 0.9999 vol x0.86 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
## 4. the banks' own rows

- `06:25:06`     BTC in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46491.72 vol $17.46bn
- `06:25:06`     BTC in fmp: not kept (NoSuchKey)
- `06:25:06`     SOL in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 68.685 vol $8.90bn; 2026-12-04 close 57.541 vol $9.40bn; 2026-12-05 close 56.562 vol $7.71bn; 2026-12-06 close 61.138 vol $2.00bn
- `06:25:06`     SOL in fmp: not kept (NoSuchKey)
- `06:25:06`     SUI in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 0.64957 vol $0.73bn; 2026-12-04 close 0.55497 vol $0.71bn; 2026-12-05 close 0.56095 vol $0.66bn; 2026-12-06 close 0.58766 vol $0.17bn
- `06:25:06`     SUI in fmp: not kept (NoSuchKey)

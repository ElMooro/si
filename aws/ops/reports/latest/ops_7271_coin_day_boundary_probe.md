# ops 7271 - when a coin's day is finished at FMP (read only), 2026-12-07 01:48 UTC

**Status:** success  
**Duration:** 1.6s  
**Finished:** 2026-12-07T01:48:04+00:00  

## Log
## 2. Massive's own day files

- `01:48:03` Massive's own file of 2026-12-06: not kept (NoSuchKey)
- `01:48:03` Massive's own file of 2026-12-05 (kept 12-06 11:20 UTC): BTC close 43021.46, 108642 coins = $4.67bn; row stamp 12-05 23:59:59
- `01:48:03` Massive's own file of 2026-12-04 (kept 12-06 11:44 UTC): BTC close 45429.12, 107766 coins = $4.90bn; row stamp 12-04 23:59:59
- `01:48:03` Massive's own file of 2026-12-03 (kept 12-05 13:44 UTC): BTC close 52752.73, 116422 coins = $6.14bn; row stamp 12-03 23:59:59
## 1. FMP's daily rows beside its hourly bars

- `01:48:03` BTCUSD daily at FMP now: 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46491.72 vol $17.46bn
- `01:48:03` BTCUSD hourly at FMP: 93 bars 2026-12-03 00:00:00 .. 2026-12-06 20:00:00; a bar: {"date": "2026-12-06 20:00:00", "open": 46148.32, "low": 45849.49, "high": 46382.15, "close": 46125.33, "volume": 1645672043.2735405}
- `01:48:03`     BTCUSD 2026-12-04: daily close 45408.55; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 45408.55, 24 bars; hourly volume in it 7.8e+10 vs daily volume 9.59e+10); runners-up start [4, 2, -6]
- `01:48:03`     BTCUSD 2026-12-05: daily close 43031.58; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 43031.58, 24 bars; hourly volume in it 6.85e+10 vs daily volume 8.44e+10); runners-up start [-4, -9, -8]
- `01:48:03`     BTCUSD 2026-12-03: FMP close 52786.49 / Massive close 52752.73 = 1.0006; FMP dollars / Massive dollars = 22.45
- `01:48:03`     BTCUSD 2026-12-04: FMP close 45408.55 / Massive close 45429.12 = 0.9995; FMP dollars / Massive dollars = 19.59
- `01:48:03`     BTCUSD 2026-12-05: FMP close 43031.58 / Massive close 43021.46 = 1.0002; FMP dollars / Massive dollars = 18.06
- `01:48:03` ETHUSD daily at FMP now: 2026-12-03 close 1612.41 vol $34.28bn; 2026-12-04 close 1412.09 vol $31.20bn; 2026-12-05 close 1328.18 vol $35.36bn; 2026-12-06 close 1433.97 vol $6.12bn
- `01:48:03` ETHUSD hourly at FMP: 93 bars 2026-12-03 00:00:00 .. 2026-12-06 20:00:00; a bar: {"date": "2026-12-06 20:00:00", "open": 1430.18, "low": 1415.96, "high": 1436.84, "close": 1430.25, "volume": 145012997}
- `01:48:03`     ETHUSD 2026-12-04: daily close 1412.09; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1412.09, 24 bars; hourly volume in it 3.28e+10 vs daily volume 3.12e+10); runners-up start [3, 4, -6]
- `01:48:03`     ETHUSD 2026-12-05: daily close 1328.18; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1328.18, 24 bars; hourly volume in it 3.57e+10 vs daily volume 3.54e+10); runners-up start [-10, -4, -6]
- `01:48:03`     ETHUSD 2026-12-03: FMP close 1612.41 / Massive close 1611.55 = 1.0005; FMP dollars / Massive dollars = 25.63
- `01:48:03`     ETHUSD 2026-12-04: FMP close 1412.09 / Massive close 1416.9 = 0.9966; FMP dollars / Massive dollars = 22.79
- `01:48:03`     ETHUSD 2026-12-05: FMP close 1328.18 / Massive close 1328.01 = 1.0001; FMP dollars / Massive dollars = 27.20
## 3. what the stand-in hands out now for the newest days

- `01:48:03`     BTC   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.89; 12-04 close 0.9995 vol x0.77; 12-05 close 1 vol x0.71 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     ETH   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.93; 12-04 close 0.9966 vol x0.83; 12-05 close 1 vol x0.99 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     SOL   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.10; 12-04 close 0.9998 vol x1.22; 12-05 close 0.9999 vol x1.00 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     XRP   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.05; 12-04 close 0.9995 vol x1.02; 12-05 close 1 vol x0.93 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     DOGE  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.13; 12-04 close 0.9997 vol x1.20; 12-05 close 1 vol x1.27 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     ADA   stand-in over Massive's own, day by day: 12-03 close 1 vol x0.96; 12-04 close 0.9984 vol x0.94; 12-05 close 0.9998 vol x0.97 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     AVAX  stand-in over Massive's own, day by day: 12-03 close 1 vol x0.99; 12-04 close 0.9995 vol x1.00; 12-05 close 0.9999 vol x0.94 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     LINK  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.91; 12-04 close 0.9861 vol x0.92; 12-05 close 0.9999 vol x0.78 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     LTC   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.10; 12-04 close 0.9985 vol x1.17; 12-05 close 0.9996 vol x1.39 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `01:48:04`     SUI   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.66; 12-04 close 0.9996 vol x0.94; 12-05 close 0.9999 vol x0.86 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
## 4. the banks' own rows

- `01:48:04`     BTC in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46491.72 vol $17.46bn
- `01:48:04`     BTC in fmp: not kept (NoSuchKey)
- `01:48:04`     SOL in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 68.685 vol $8.90bn; 2026-12-04 close 57.541 vol $9.40bn; 2026-12-05 close 56.562 vol $7.71bn; 2026-12-06 close 61.138 vol $2.00bn
- `01:48:04`     SOL in fmp: not kept (NoSuchKey)
- `01:48:04`     SUI in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 0.64957 vol $0.73bn; 2026-12-04 close 0.55497 vol $0.71bn; 2026-12-05 close 0.56095 vol $0.66bn; 2026-12-06 close 0.58766 vol $0.17bn
- `01:48:04`     SUI in fmp: not kept (NoSuchKey)

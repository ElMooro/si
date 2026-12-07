# ops 7271 - when a coin's day is finished at FMP (read only), 2026-12-07 00:30 UTC

**Status:** success  
**Duration:** 5.6s  
**Finished:** 2026-12-07T00:30:30+00:00  

## Log
## 2. Massive's own day files

- `00:30:25` Massive's own file of 2026-12-06: not kept (NoSuchKey)
- `00:30:25` Massive's own file of 2026-12-05 (kept 12-06 11:20 UTC): BTC close 43021.46, 108642 coins = $4.67bn; row stamp 12-05 23:59:59
- `00:30:25` Massive's own file of 2026-12-04 (kept 12-06 11:44 UTC): BTC close 45429.12, 107766 coins = $4.90bn; row stamp 12-04 23:59:59
- `00:30:25` Massive's own file of 2026-12-03 (kept 12-05 13:44 UTC): BTC close 52752.73, 116422 coins = $6.14bn; row stamp 12-03 23:59:59
## 1. FMP's daily rows beside its hourly bars

- `00:30:26` BTCUSD daily at FMP now: 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46491.72 vol $17.46bn
- `00:30:26` BTCUSD hourly at FMP: 92 bars 2026-12-03 00:00:00 .. 2026-12-06 19:00:00; a bar: {"date": "2026-12-06 19:00:00", "open": 46379.36, "low": 46335.73, "high": 46642.65, "close": 46595.37, "volume": 191072887}
- `00:30:26`     BTCUSD 2026-12-04: daily close 45408.55; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 45408.55, 24 bars; hourly volume in it 7.8e+10 vs daily volume 9.59e+10); runners-up start [4, 2, -6]
- `00:30:26`     BTCUSD 2026-12-05: daily close 43031.58; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 43031.58, 24 bars; hourly volume in it 6.85e+10 vs daily volume 8.44e+10); runners-up start [-4, -9, -8]
- `00:30:26`     BTCUSD 2026-12-03: FMP close 52786.49 / Massive close 52752.73 = 1.0006; FMP dollars / Massive dollars = 22.45
- `00:30:26`     BTCUSD 2026-12-04: FMP close 45408.55 / Massive close 45429.12 = 0.9995; FMP dollars / Massive dollars = 19.59
- `00:30:26`     BTCUSD 2026-12-05: FMP close 43031.58 / Massive close 43021.46 = 1.0002; FMP dollars / Massive dollars = 18.06
- `00:30:26` ETHUSD daily at FMP now: 2026-12-03 close 1612.41 vol $34.28bn; 2026-12-04 close 1412.09 vol $31.20bn; 2026-12-05 close 1328.18 vol $35.36bn; 2026-12-06 close 1433.97 vol $6.12bn
- `00:30:27` ETHUSD hourly at FMP: 92 bars 2026-12-03 00:00:00 .. 2026-12-06 19:00:00; a bar: {"date": "2026-12-06 19:00:00", "open": 1430.64, "low": 1427.29, "high": 1435.13, "close": 1433.88, "volume": 95307111}
- `00:30:27`     ETHUSD 2026-12-04: daily close 1412.09; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1412.09, 24 bars; hourly volume in it 3.28e+10 vs daily volume 3.12e+10); runners-up start [3, 4, -6]
- `00:30:27`     ETHUSD 2026-12-05: daily close 1328.18; the hourly window whose last close is nearest starts -5 h from the date's 00:00 on FMP's own clock (last close 1328.18, 24 bars; hourly volume in it 3.57e+10 vs daily volume 3.54e+10); runners-up start [-10, -4, -6]
- `00:30:27`     ETHUSD 2026-12-03: FMP close 1612.41 / Massive close 1611.55 = 1.0005; FMP dollars / Massive dollars = 25.63
- `00:30:27`     ETHUSD 2026-12-04: FMP close 1412.09 / Massive close 1416.9 = 0.9966; FMP dollars / Massive dollars = 22.79
- `00:30:27`     ETHUSD 2026-12-05: FMP close 1328.18 / Massive close 1328.01 = 1.0001; FMP dollars / Massive dollars = 27.20
## 3. what the stand-in hands out now for the newest days

- `00:30:27`     BTC   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.89; 12-04 close 0.9995 vol x0.77; 12-05 close 1 vol x0.71 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:28`     ETH   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.93; 12-04 close 0.9966 vol x0.83; 12-05 close 1 vol x0.99 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:28`     SOL   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.10; 12-04 close 0.9998 vol x1.22; 12-05 close 0.9999 vol x1.00 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:28`     XRP   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.05; 12-04 close 0.9995 vol x1.02; 12-05 close 1 vol x0.93 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:28`     DOGE  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x1.13; 12-04 close 0.9997 vol x1.20; 12-05 close 1 vol x1.27 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:29`     ADA   stand-in over Massive's own, day by day: 12-03 close 1 vol x0.96; 12-04 close 0.9984 vol x0.94; 12-05 close 0.9998 vol x0.97 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:29`     AVAX  stand-in over Massive's own, day by day: 12-03 close 1 vol x0.99; 12-04 close 0.9995 vol x1.00; 12-05 close 0.9999 vol x0.94 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:29`     LINK  stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.91; 12-04 close 0.9861 vol x0.92; 12-05 close 0.9999 vol x0.78 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:29`     LTC   stand-in over Massive's own, day by day: 12-03 close 1 vol x1.10; 12-04 close 0.9985 vol x1.17; 12-05 close 0.9996 vol x1.39 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
- `00:30:29`     SUI   stand-in over Massive's own, day by day: 12-03 close 1.001 vol x0.66; 12-04 close 0.9996 vol x0.94; 12-05 close 0.9999 vol x0.86 | {"source": "fmp-price-bank", "newest": "2026-12-05", "not_carried": ["vw", "n"], "withheld": "2026-12-06 and later: not a finished day at the source when its fi
## 4. the banks' own rows

- `00:30:30`     BTC in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 52786.49 vol $137.90bn; 2026-12-04 close 45408.55 vol $95.89bn; 2026-12-05 close 43031.58 vol $84.40bn; 2026-12-06 close 46491.72 vol $17.46bn
- `00:30:30`     BTC in fmp: not kept (NoSuchKey)
- `00:30:30`     SOL in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 68.685 vol $8.90bn; 2026-12-04 close 57.541 vol $9.40bn; 2026-12-05 close 56.562 vol $7.71bn; 2026-12-06 close 61.138 vol $2.00bn
- `00:30:30`     SOL in fmp: not kept (NoSuchKey)
- `00:30:30`     SUI in exchange-bars (written 12-07 00:20 UTC): 2026-12-03 close 0.64957 vol $0.73bn; 2026-12-04 close 0.55497 vol $0.71bn; 2026-12-05 close 0.56095 vol $0.66bn; 2026-12-06 close 0.58766 vol $0.17bn
- `00:30:30`     SUI in fmp: not kept (NoSuchKey)

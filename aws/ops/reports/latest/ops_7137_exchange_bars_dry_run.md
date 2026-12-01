# 7137 - coins and currency crosses from FMP: dry run of justhodl-exchange-bars 1.0.0 (read-only), 2026-12-01T23:28+00:00

**Status:** success  
**Duration:** 65.5s  
**Finished:** 2026-12-01T23:29:19+00:00  

## Data

| failed_checks | kept | left |
|---|---|---|
| 0 | 10 | 2 |

## Log
## 1. the engine's dry run

- `23:28:32` BTCUSD   {"days": 4352, "first": "2015-01-01", "newest": "2026-11-30", "added": 4352, "changed": 0}
- `23:28:32` ETHUSD   {"days": 4133, "first": "2015-08-07", "newest": "2026-11-30", "added": 4133, "changed": 0}
- `23:28:32` SOLUSD   {"days": 2426, "first": "2020-04-10", "newest": "2026-11-30", "added": 2426, "changed": 0}
- `23:28:32` XRPUSD   {"days": 3611, "first": "2017-01-02", "newest": "2026-11-30", "added": 3611, "changed": 0}
- `23:28:32` DOGEUSD  {"days": 3471, "first": "2017-05-31", "newest": "2026-11-30", "added": 3471, "changed": 0}
- `23:28:32` AVAXUSD  {"left_to_the_price_bank": "2026-12-01"}
- `23:28:32` LINKUSD  {"days": 3360, "first": "2017-09-19", "newest": "2026-11-30", "added": 3360, "changed": 0}
- `23:28:32` ADAUSD   {"left_to_the_price_bank": "2026-12-01"}
- `23:28:32` PEPEUSD  {"days": 1322, "first": "2023-04-19", "newest": "2026-11-30", "added": 1322, "changed": 0}
- `23:28:32` AUDJPY   {"days": 3194, "first": "2015-01-01", "newest": "2026-11-30", "added": 3194, "changed": 0}
- `23:28:32` EURJPY   {"days": 3195, "first": "2015-01-01", "newest": "2026-11-30", "added": 3195, "changed": 0}
- `23:28:32` NZDJPY   {"days": 3193, "first": "2015-01-01", "newest": "2026-11-30", "added": 3193, "changed": 0}
- `23:28:32` it asked FMP 29 times in 18 s
- `23:28:32` ✅ every symbol is kept here (10) or left to the price bank (2): ['AVAXUSD', 'ADAUSD']; not read or refused: {}
- `23:28:32` ✅ what it would keep reaches the last finished days
## 2. FMP's finished days against Massive's own daily bars

- `23:28:33` X:BTCUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.010%); open/high/low within 1% on 75; only FMP ['2026-12-01']; only Massive []
- `23:28:35` X:ETHUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.013%); open/high/low within 1% on 73; only FMP ['2026-12-01']; only Massive []
- `23:28:36` X:SOLUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.012%); open/high/low within 1% on 75; only FMP ['2026-12-01']; only Massive []
- `23:28:38` X:XRPUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.015%); open/high/low within 1% on 74; only FMP ['2026-12-01']; only Massive []
- `23:28:39` X:DOGEUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 98.7% (median apart 0.018%); open/high/low within 1% on 74; only FMP ['2026-12-01']; only Massive []
- `23:29:11` X:AVAXUSD: FMP 76 days ({'Mon': 11, 'Tue': 11, 'Wed': 10, 'Thu': 11, 'Fri': 11, 'Sat': 11, 'Sun': 11}); Massive HTTP 429
- `23:29:12` X:LINKUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.017%); open/high/low within 1% on 75; only FMP ['2026-12-01']; only Massive []
- `23:29:14` X:ADAUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.015%); open/high/low within 1% on 75; only FMP ['2026-12-01']; only Massive []
- `23:29:15` X:PEPEUSD: FMP 76 days, Massive 75, in both 75; close within 0.5% on 100.0% (median apart 0.058%); open/high/low within 1% on 67; only FMP ['2026-12-01']; only Massive []
- `23:29:16` C:AUDJPY: FMP 65 days, Massive 64, in both 64; close within 0.5% on 100.0% (median apart 0.053%); open/high/low within 1% on 64; only FMP ['2026-12-01']; only Massive []
- `23:29:18` C:EURJPY: FMP 65 days, Massive 64, in both 64; close within 0.5% on 98.4% (median apart 0.038%); open/high/low within 1% on 63; only FMP ['2026-12-01']; only Massive []
- `23:29:19` C:NZDJPY: FMP 65 days, Massive 64, in both 64; close within 0.5% on 98.4% (median apart 0.059%); open/high/low within 1% on 63; only FMP ['2026-12-01']; only Massive []
- `23:29:19` ✅ the closes agree within 0.5% on a median 100.0% of days over 11 symbols
- `23:29:19` ✅ the dry run is clean

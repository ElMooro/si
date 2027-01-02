# 7138 - coins and currency crosses from FMP: first light, 2026-12-02T00:24+00:00

**Status:** success  
**Duration:** 29.9s  
**Finished:** 2026-12-02T00:25:16+00:00  

## Data

| failed_checks | kept | left | ran | requests |
|---|---|---|---|---|
| 0 | 10 | 2 | 2026-12-02T00:24:47+00:00 | 29 |

## Log
## The function, its code, its schedule

- `00:24:46` justhodl-exchange-bars: python3.12, 512 MB, 240 s, state Active, last update Successful, code changed 2026-12-02T00:23:37
- `00:24:46` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'xb_build.py']
- `00:24:47` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `00:24:47` ✅ the function and justhodl-exchange-bars-daily cron(20 0 * * ? *) (UTC, target justhodl-exchange-bars) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `00:24:47` ✅ manifest uploaded: 1061 entries + justhodl-exchange-bars-daily cron(20 0 * * ? *); backup backups/schedule-manifest/20261202T002447Z/ in the private bucket
## First light: one run

- `00:24:47` ONE run started by hand at 00:24:47 UTC (HTTP 202)
- `00:25:06` data/warm/exchange-bars/manifest.json was written 00:25:05 UTC, 17 s after the start
## What it wrote

- `00:25:14` {"schema": "exchange-bars-manifest.v1", "engine": "justhodl-exchange-bars", "version": "1.0.0", "generated_at": "2026-12-02T00:24:48+00:00", "source": "fmp:historical-price-eod/full", "last_run": {"fmp_requests": 29, "seconds": 16.0}}
- `00:25:14`   BTCUSD   {"days": 4353, "first": "2015-01-01", "newest": "2026-12-01", "added": 4353, "changed": 0, "written": true}
- `00:25:14`   ETHUSD   {"days": 4134, "first": "2015-08-07", "newest": "2026-12-01", "added": 4134, "changed": 0, "written": true}
- `00:25:14`   SOLUSD   {"days": 2427, "first": "2020-04-10", "newest": "2026-12-01", "added": 2427, "changed": 0, "written": true}
- `00:25:14`   XRPUSD   {"days": 3612, "first": "2017-01-02", "newest": "2026-12-01", "added": 3612, "changed": 0, "written": true}
- `00:25:14`   DOGEUSD  {"days": 3472, "first": "2017-05-31", "newest": "2026-12-01", "added": 3472, "changed": 0, "written": true}
- `00:25:14`   AVAXUSD  {"left_to_the_price_bank": "2026-12-01"}
- `00:25:14`   LINKUSD  {"days": 3361, "first": "2017-09-19", "newest": "2026-12-01", "added": 3361, "changed": 0, "written": true}
- `00:25:14`   ADAUSD   {"left_to_the_price_bank": "2026-12-01"}
- `00:25:14`   PEPEUSD  {"days": 1323, "first": "2023-04-19", "newest": "2026-12-01", "added": 1323, "changed": 0, "written": true}
- `00:25:14`   AUDJPY   {"days": 3195, "first": "2015-01-01", "newest": "2026-12-01", "added": 3195, "changed": 0, "written": true}
- `00:25:14`   EURJPY   {"days": 3196, "first": "2015-01-01", "newest": "2026-12-01", "added": 3196, "changed": 0, "written": true}
- `00:25:14`   NZDJPY   {"days": 3194, "first": "2015-01-01", "newest": "2026-12-01", "added": 3194, "changed": 0, "written": true}
- `00:25:14` ✅ every symbol is kept (10) or left to the price bank (2: ['AVAXUSD', 'ADAUSD']); not read or refused: {}
- `00:25:14` ✅ each kept document holds the days its manifest line says, newest first, the day still running left out
- `00:25:14` ✅ the stand-in for Massive answers X:BTCUSD from it: 12 bars, the last ('2026-12-01', 59565.43)
- `00:25:14` ✅ the stand-in for Massive answers X:ETHUSD from it: 12 bars, the last ('2026-12-01', 1660.33)
- `00:25:15` ✅ the stand-in for Massive answers C:AUDJPY from it: 10 bars, the last ('2026-12-01', 106.496)
## The run's own account

- `00:25:15` REPORT RequestId: 1175d830-ed55-45ef-be06-9fb1b4fa735a	Duration: 16062.18 ms	Billed Duration: 16518 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 455.21 ms	
XRAY TraceId: 1-6b0f654f-[hex]	SegmentId: 0dcab85c42254b62	Sampled: true
- `00:25:16` ✅ no error, timeout or memory failure in its log: []
- `00:25:16` ✅ justhodl-exchange-bars is lit

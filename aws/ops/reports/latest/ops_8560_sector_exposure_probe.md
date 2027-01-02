# ops 8560 - sector exposure probe

**Status:** success  
**Duration:** 16.3s  
**Finished:** 2026-12-16T15:39:41+00:00  

## Log
## FMP S&P 500 sector indexes (light, from 1990)

- `15:39:25` ^SP500-10 none: []
- `15:39:26` ✅ ^SP500-15 3028 rows 1990-01-02..2001-12-31
- `15:39:26` ✅ ^SP500-20 2184 rows 1993-05-04..2001-12-31
- `15:39:27` ✅ ^SP500-25 2184 rows 1993-05-04..2001-12-31
- `15:39:27` ✅ ^SP500-30 2184 rows 1993-05-04..2001-12-31
- `15:39:28` ✅ ^SP500-35 2268 rows 1993-01-04..2001-12-31
- `15:39:29` ✅ ^SP500-40 2184 rows 1993-05-04..2001-12-31
- `15:39:29` ✅ ^SP500-45 3028 rows 1990-01-02..2001-12-31
- `15:39:30` ✅ ^SP500-50 2184 rows 1993-05-04..2001-12-31
- `15:39:30` ✅ ^SP500-55 3028 rows 1990-01-02..2001-12-31
- `15:39:31` ^SP500-60 none: []
## Yahoo S&P 500 sector indexes (daily, from 1990)

- `15:39:31` ^SP500-10 error HTTP Error 404: Not Found
- `15:39:31` ✅ ^SP500-15 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:32` ✅ ^SP500-20 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:33` ✅ ^SP500-25 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:33` ✅ ^SP500-30 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:34` ✅ ^SP500-35 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:35` ✅ ^SP500-40 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:35` ✅ ^SP500-45 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:36` ✅ ^SP500-50 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:37` ✅ ^SP500-55 1 closes 2026-12-16..2026-12-16 first-gap-median None s
- `15:39:38` ✅ ^SP500-60 6338 closes 2001-10-09..2026-12-16 first-gap-median 86400 s
## asset-performance bank, sector ETFs

- `15:39:39` ✅ ^GSPC 9307 rows 1990-01-02..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ SPY 8528 rows 1993-01-29..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLK 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLF 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLV 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLY 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLP 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:39` ✅ XLE 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ XLI 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ XLU 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ XLB 7038 rows 1998-12-22..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ XLRE 2813 rows 2015-10-08..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ XLC 2135 rows 2018-06-19..2026-12-15 src fmp at 2026-12-16
- `15:39:40` ✅ RSP 5945 rows 2003-05-01..2026-12-15 src fmp at 2026-12-16
## schedules

- `15:39:40` justhodl-sector-tilt-research-hourly cron(46 18 * * ? *) justhodl-sector-tilt state=DISABLED
- `15:39:41` rule justhodl-sector-capital-fusion-sched cron(37 23 ? * MON-FRI *) ENABLED
- `15:39:41` rule justhodl-sector-emergence-daily cron(5 22 * * ? *) ENABLED
- `15:39:41` rule justhodl-sector-emergence-sched cron(20 21 ? * MON-FRI *) DISABLED
- `15:39:41` rule justhodl-sector-flow-state-sched cron(15 21 ? * MON-FRI *) ENABLED
- `15:39:41` rule justhodl-sector-rotation-6h cron(12 18 * * ? *) DISABLED
- `15:39:41` rule justhodl-sector-rotation-hourly cron(38 18 * * ? *) ENABLED
- `15:39:41` rule justhodl-sector-rotation-sched cron(5 21 ? * MON-FRI *) DISABLED
## last tilt and rotation runs

- `15:39:41` justhodl-sector-tilt stream last 2026-12-15 18:06
- `15:39:41` justhodl-sector-tilt stream last 2026-12-14 18:06
- `15:39:41` justhodl-sector-tilt stream last 2026-12-13 18:06
- `15:39:41` justhodl-sector-tilt stream last 2026-12-12 18:06
- `15:39:41` justhodl-sector-tilt stream last 2026-12-11 19:02
- `15:39:41` justhodl-sector-tilt stream last 2026-12-11 18:07
- `15:39:41` justhodl-sector-rotation stream last 2026-12-15 18:38
- `15:39:41` justhodl-sector-rotation stream last 2026-12-14 18:38
- `15:39:41` justhodl-sector-rotation stream last 2026-12-13 18:38
- `15:39:41` justhodl-sector-rotation stream last 2026-12-12 18:38
- `15:39:41` justhodl-sector-rotation stream last 2026-12-11 19:01
- `15:39:41` justhodl-sector-rotation stream last 2026-12-11 18:39

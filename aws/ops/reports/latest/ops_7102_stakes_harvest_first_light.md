# 7102 - the Schedule 13D / 13G bank: first light, 2026-11-30T17:28+00:00

**Status:** success  
**Duration:** 19.9s  
**Finished:** 2026-11-30T17:28:32+00:00  

## Data

| failed_checks | filings | ran | read_now | through |
|---|---|---|---|---|
| 0 | 14179 | 2026-11-30T17:28:16+00:00 | 0 | 2026-11-27 |

## Log
## The function, its code, its schedule

- `17:28:13` justhodl-stakes-harvest: python3.12, 1024 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T16:50:56
- `17:28:14` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'sk_parse.py']
- `17:28:14` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `17:28:14` ✅ the function and justhodl-stakes-harvest-daily cron(41 10 * * ? *) (UTC, target justhodl-stakes-harvest) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `17:28:16` ✅ manifest uploaded: 1056 entries + justhodl-stakes-harvest-daily cron(41 10 * * ? *); backup backups/schedule-manifest/20261130T172815Z/ in the private bucket
## The first fill

- `17:28:16` the fill's manifest of 2026-11-30T17:17:42+00:00: 14179 filings kept over 5 months, 0 left, through 2026-11-27
## First light: one run

- `17:28:16` ONE run started by hand at 17:28:16 UTC (HTTP 202)
- `17:28:23` data/warm/stakes-harvest/manifest.json was written 17:28:19 UTC, 2 s after the start
## What it wrote

- `17:28:31` manifest: {"engine": "justhodl-stakes-harvest", "version": "1.0.0", "schema": "stakes-harvest.v1", "generated_at": "2026-11-30T17:28:18+00:00", "through": "2026-11-27", "read_now": 0, "left": 0, "listed": 164, "listed_since": "2026-11-22", "errors": {}, "filings": 14179, "run_seconds": 1.1, "dry_run": false}
- `17:28:31` ✅ the function's own run: 0 read now, 14179 on file, 0 left, listed 164 since 2026-11-22; 1.1 s
- `17:28:31` ✅ the state follows: read through 2026-11-27, 14179 filings accounted for
## The run's own account

- `17:28:32` REPORT RequestId: 235ce72f-53ba-49d7-91cf-091ad0392689	Duration: 1198.18 ms	Billed Duration: 1542 ms	Memory Size: 1024 MB	Max Memory Used: 169 MB	Init Duration: 343.64 ms	
XRAY TraceId: 1-6b0db230-[hex]	SegmentId: 53c2a8c182f4d43d	Sampled: true
- `17:28:32` ✅ no error, timeout or memory failure in its log: []
- `17:28:32` ✅ justhodl-stakes-harvest is lit

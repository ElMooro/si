# ops 7087 - why justhodl-equity-research throttles (configuration, account concurrency, 72 h of CloudWatch; read-only)

**Status:** success  
**Duration:** 1.5s  
**Finished:** 2026-11-30T11:22:23+00:00  

## Data

| account_limit | account_unreserved | inv_72h | memory | modified | reserved_concurrency | state | throttles_72h | timeout |
|---|---|---|---|---|---|---|---|---|
| 1000 | 652 | 214 | 1024 | 2026-11-21T18:14:10.000+0000 | 2 | Active | 241 | 300 |

## Log
## A. function configuration

- `11:22:22` state Active | last update Successful | modified 2026-11-21T18:14:10.000+0000 | runtime python3.12 | timeout 300 s | memory 1024 MB | code sha 2896i7zPmMTBX7+o/y8H3DzylRNJYcqTmgzytaJtkZY=
- `11:22:22` environment keys (names only): ['ANTHROPIC_API_KEY', 'FMP_KEY', 'FRED_KEY', 'POLYGON_API_KEY', 'POLYGON_KEY']
- `11:22:22` reserved concurrency: 2 (None = shares the account's unreserved pool)
- `11:22:22` ⚠ reserved concurrency is 2: the 3th concurrent visitor throttles; two throttles a morning fit a page that fires several requests at once
- `11:22:22` function URL: auth NONE | invoke mode BUFFERED | created 2026-06-01T23:12:28.311085161Z
- `11:22:22` event source mappings: 0
## B. account concurrency

- `11:22:22` concurrent executions limit 1000 | unreserved 652 | function count 932 | total code size 0.9 GB
## C. CloudWatch, last 72 h by hour (only hours with activity)

- `11:22:23` 72 h totals: invocations 214 | throttles 241 | errors 0 | hours with activity 39
- `11:22:23`   11-27 11:00: invocations 8 | throttles 7 | errors 0 | concurrent_max 2 | duration_p90_ms 3647
- `11:22:23`   11-27 12:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 2 | duration_p90_ms 3387
- `11:22:23`   11-27 13:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 1 | duration_p90_ms 4853
- `11:22:23`   11-27 20:00: invocations 1 | throttles 0 | errors 0 | concurrent_max 1 | duration_p90_ms 2
- `11:22:23`   11-28 03:00: invocations 2 | throttles 2 | errors 0 | concurrent_max 2 | duration_p90_ms 4077
- `11:22:23`   11-28 04:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 3870
- `11:22:23`   11-28 05:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 3723
- `11:22:23`   11-28 07:00: invocations 18 | throttles 35 | errors 0 | concurrent_max 2 | duration_p90_ms 4069
- `11:22:23`   11-28 09:00: invocations 1 | throttles 0 | errors 0 | concurrent_max 1 | duration_p90_ms 836
- `11:22:23`   11-28 14:00: invocations 2 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 3497
- `11:22:23`   11-28 15:00: invocations 9 | throttles 9 | errors 0 | concurrent_max 2 | duration_p90_ms 3630
- `11:22:23`   11-28 16:00: invocations 12 | throttles 11 | errors 0 | concurrent_max 2 | duration_p90_ms 4080
- `11:22:23`   11-28 17:00: invocations 10 | throttles 9 | errors 0 | concurrent_max 2 | duration_p90_ms 3629
- `11:22:23`   11-28 18:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 2 | duration_p90_ms 3179
- `11:22:23`   11-28 19:00: invocations 8 | throttles 8 | errors 0 | concurrent_max 2 | duration_p90_ms 3429
- `11:22:23`   11-28 20:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 2 | duration_p90_ms 3581
- `11:22:23`   11-28 21:00: invocations 8 | throttles 6 | errors 0 | concurrent_max 2 | duration_p90_ms 4904
- `11:22:23`   11-28 22:00: invocations 4 | throttles 5 | errors 0 | concurrent_max 2 | duration_p90_ms 3637
- `11:22:23`   11-28 23:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 2 | duration_p90_ms 3778
- `11:22:23`   11-29 00:00: invocations 7 | throttles 7 | errors 0 | concurrent_max 2 | duration_p90_ms 4075
- `11:22:23`   11-29 01:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 3679
- `11:22:23`   11-29 02:00: invocations 2 | throttles 3 | errors 0 | concurrent_max 2 | duration_p90_ms 3380
- `11:22:23`   11-29 03:00: invocations 8 | throttles 5 | errors 0 | concurrent_max 2 | duration_p90_ms 4028
- `11:22:23`   11-29 04:00: invocations 6 | throttles 5 | errors 0 | concurrent_max 2 | duration_p90_ms 4093
- `11:22:23`   11-29 05:00: invocations 8 | throttles 8 | errors 0 | concurrent_max 2 | duration_p90_ms 3442
- `11:22:23`   11-29 06:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 5870
- `11:22:23`   11-29 07:00: invocations 20 | throttles 33 | errors 0 | concurrent_max 2 | duration_p90_ms 3806
- `11:22:23`   11-29 08:00: invocations 4 | throttles 4 | errors 0 | concurrent_max 2 | duration_p90_ms 4160
- `11:22:23`   11-29 10:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 3833
- `11:22:23`   11-29 15:00: invocations 2 | throttles 0 | errors 0 | concurrent_max 2 | duration_p90_ms 3900
- `11:22:23`   11-29 16:00: invocations 4 | throttles 6 | errors 0 | concurrent_max 2 | duration_p90_ms 4881
- `11:22:23`   11-29 17:00: invocations 3 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 4034
- `11:22:23`   11-29 18:00: invocations 2 | throttles 0 | errors 0 | concurrent_max 2 | duration_p90_ms 4012
- `11:22:23`   11-29 20:00: invocations 2 | throttles 1 | errors 0 | concurrent_max 2 | duration_p90_ms 4166
- `11:22:23`   11-29 21:00: invocations 2 | throttles 2 | errors 0 | concurrent_max 2 | duration_p90_ms 2
- `11:22:23`   11-29 23:00: invocations 4 | throttles 2 | errors 0 | concurrent_max 2 | duration_p90_ms 3867
- `11:22:23`   11-30 02:00: invocations 8 | throttles 7 | errors 0 | concurrent_max 2 | duration_p90_ms 4238
- `11:22:23`   11-30 05:00: invocations 4 | throttles 6 | errors 0 | concurrent_max 2 | duration_p90_ms 4447
- `11:22:23`   11-30 07:00: invocations 20 | throttles 38 | errors 0 | concurrent_max 2 | duration_p90_ms 4187
- `11:22:23` ⚠ throttles (241) >= invocations (214) over 72 h: more requests are refused than served - a concurrency setting, not a traffic spike
- `11:22:23` ✅ read-only; nothing invoked, nothing changed

# ops 18407 - KA metrics runs and symdir failures

**Status:** success  
**Duration:** 1.2s  
**Finished:** 2026-12-26T09:53:07+00:00  

## Data

| asynceventsdropped | deadlettererrors | errors | expr | fn | governor_tags | invocations | reserved | schedule | state | throttles |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  | justhodl-ka-metrics |  |  | 2 |  |  |  |
|  |  |  | cron(46 13 * * ? *) |  |  |  |  | justhodl-ka-metrics-hourly | ENABLED |  |
| 1 | 0 | 4 |  | justhodl-ka-metrics |  | 23 |  |  |  | 0 |
|  |  |  |  | justhodl-symdir |  |  | 10 |  |  |  |
| 3 | 0 | 108 |  | justhodl-symdir |  | 73110 |  |  |  | 22320 |

## Log
## justhodl-ka-metrics

- `09:53:06` 12-23 22 inv 1 err 0 thr 0 dlq 0
- `09:53:06` 12-24 09 inv 2 err 0 thr 0 dlq 0
- `09:53:06` 12-24 12 inv 2 err 2 thr 0 dlq 0
- `09:53:06` 12-24 13 inv 1 err 1 thr 0 dlq 0
- `09:53:06` 12-24 23 inv 0 err 0 thr 0 dlq 0
- `09:53:06` 12-25 00 inv 1 err 0 thr 0 dlq 0
- `09:53:06` 12-25 09 inv 1 err 0 thr 0 dlq 0
- `09:53:06` 12-25 12 inv 1 err 1 thr 0 dlq 0
- `09:53:06` 12-25 13 inv 1 err 0 thr 0 dlq 0
- `09:53:06` 12-25 19 inv 1 err 0 thr 0 dlq 0
- `09:53:06` 12-25 21 inv 12 err 0 thr 0 dlq 0
## justhodl-symdir

- `09:53:07` 12-25 11 inv 5887 err 20 thr 2158 dlq 0
- `09:53:07` 12-25 12 inv 7005 err 68 thr 1222 dlq 0
- `09:53:07` 12-25 13 inv 825 err 20 thr 5607 dlq 0
- `09:53:07` 12-25 14 inv 0 err 0 thr 7791 dlq 0
- `09:53:07` 12-25 15 inv 0 err 0 thr 2115 dlq 0
- `09:53:07` 12-25 16 inv 0 err 0 thr 1890 dlq 0
- `09:53:07` 12-25 17 inv 0 err 0 thr 701 dlq 0
- `09:53:07` 12-25 18 inv 0 err 0 thr 547 dlq 0
- `09:53:07` 12-25 19 inv 1500 err 0 thr 196 dlq 0
- `09:53:07` 12-25 20 inv 501 err 0 thr 2 dlq 0
- `09:53:07` 12-25 21 inv 479 err 0 thr 44 dlq 0
- `09:53:07` 12-25 22 inv 533 err 0 thr 14 dlq 0
- `09:53:07` 12-25 23 inv 266 err 0 thr 10 dlq 0
- `09:53:07` 12-26 01 inv 232 err 0 thr 7 dlq 0
- `09:53:07` 12-26 02 inv 734 err 0 thr 13 dlq 0
- `09:53:07` 12-26 03 inv 573 err 0 thr 3 dlq 0

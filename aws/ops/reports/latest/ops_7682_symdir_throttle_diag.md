# ops 7682 - series service 429s (read-only)

**Status:** success  
**Duration:** 3.9s  
**Finished:** 2026-12-13T04:57:41+00:00  

## Data

| invocations_24h | reserved | throttles_24h |
|---|---|---|
| 23689.0 | 0 | 5605.0 |

## Log
- `04:57:38` function: state=Active last_update=Successful memory=6144 timeout=900 modified=2026-12-13T02:07:43.000+0000
- `04:57:38` reserved concurrency: 0 (None = unreserved, 0 = held)
- `04:57:38` function urls: [('https://kin3erhrht63e6j7iwbckozy4u0lxsga.lambda-url.us-east-1.on.aws/', 'NONE', 'BUFFERED')]
- `04:57:38` account: limit=1000 unreserved=684
- `04:57:39` hour (UTC)   invocations throttles errors max_concurrent avg_ms
- `04:57:39` 12-12 04  251.0 0.0 0.0 13.0 2018.0
- `04:57:39` 12-12 05  19.0 0.0 0.0 6.0 1507.1
- `04:57:39` 12-12 06  340.0 0.0 0.0 6.0 771.4
- `04:57:39` 12-12 07  457.0 0.0 0.0 10.0 560.3
- `04:57:39` 12-12 10  21.0 0.0 0.0 3.0 185.4
- `04:57:39` 12-12 11  23.0 0.0 0.0 2.0 2332.1
- `04:57:39` 12-12 12  49.0 0.0 0.0 2.0 2037.7
- `04:57:39` 12-12 13  348.0 0.0 0.0 12.0 787.7
- `04:57:39` 12-12 14  1180.0 0.0 0.0 6.0 352.5
- `04:57:39` 12-12 15  1568.0 0.0 0.0 12.0 413.4
- `04:57:39` 12-12 16  2287.0 0.0 0.0 14.0 466.3
- `04:57:39` 12-12 17  892.0 0.0 0.0 9.0 443.7
- `04:57:39` 12-12 18  629.0 0.0 0.0 12.0 588.3
- `04:57:39` 12-12 19  59.0 0.0 0.0 6.0 2262.9
- `04:57:39` 12-12 20  2478.0 0.0 0.0 19.0 4596.9
- `04:57:39` 12-12 21  12486.0 0.0 0.0 18.0 903.9
- `04:57:39` 12-12 22  602.0 625.0 0.0 2.0 391.0
- `04:57:39` 12-12 23  0 2852.0 0.0 - -
- `04:57:39` 12-13 00  0 897.0 0.0 - -
- `04:57:39` 12-13 01  0 841.0 0.0 - -
- `04:57:39` 12-13 02  0 177.0 0.0 - -
- `04:57:39` 12-13 03  0 213.0 0.0 - -
- `04:57:40` account max concurrent per hour (6 h): [('00', 4.0), ('01', 15.0), ('02', 23.0), ('03', 6.0), ('22', 7.0), ('23', 4.0)]
- `04:57:40` governor stage=NORMAL ledger entries=7; symdir entries: {"lambda:justhodl-symdir": {"anomaly": {"baseline_days": 11, "err": 0, "fn": "justhodl-symdir", "inv": 12245, "kind": "invocations", "limit": {"inv": 3831, "usd": 1.0}, "usd": 0.999}, "applied_at": "2026-12-12T23:07:37.744018+00:00", "before": {"reserved": 30}, "hold_no": 1, "id": "justhodl-symdir", "key": "lambda:justhodl-symdir", "lever": "lambda", "release_after": "2026-12-13T05:07:37.744018+00:00", "restorable": true, "stage": "ANOM", "status": "applied"}}
- `04:57:40` governor released entries for symdir: [{"at": "2026-11-02T15:44:47.324976+00:00", "key": "lambda:justhodl-symdir", "stage": "FREEZE", "status": "restored"}]
- `04:57:40` governor control: mode=enforce exempt_functions=['justhodl-guardrail-notify', 'justhodl-supabase-keepalive', 'justhodl-dr-snapshot'] exempt_prefixes=[]
- `04:57:41` governor log 12-12 05:07 [governor] meter: 1.0 h window, 49 functions ran, fleet $2.46/day; month-to-date top: justhodl-symdir $4.59, justhodl-polygon-bank $2.33, justhodl-eia-bank $1.63
- `04:57:41` direct /health -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `04:57:41` direct /series?id=FRED%3AWALCL -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'

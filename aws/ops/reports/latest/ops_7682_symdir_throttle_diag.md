# ops 7682 - series service 429s (read-only)

**Status:** success  
**Duration:** 3.6s  
**Finished:** 2026-12-13T00:49:47+00:00  

## Data

| invocations_24h | reserved | throttles_24h |
|---|---|---|
| 26642.0 | 0 | 3190.0 |

## Log
- `00:49:44` function: state=Active last_update=Successful memory=6144 timeout=900 modified=2026-12-12T23:31:30.000+0000
- `00:49:44` reserved concurrency: 0 (None = unreserved, 0 = held)
- `00:49:44` function urls: [('https://kin3erhrht63e6j7iwbckozy4u0lxsga.lambda-url.us-east-1.on.aws/', 'NONE', 'BUFFERED')]
- `00:49:44` account: limit=1000 unreserved=684
- `00:49:45` hour (UTC)   invocations throttles errors max_concurrent avg_ms
- `00:49:45` 12-12 00  1630.0 0.0 0.0 14.0 402.6
- `00:49:45` 12-12 01  576.0 0.0 0.0 12.0 606.9
- `00:49:45` 12-12 02  473.0 0.0 0.0 12.0 567.7
- `00:49:45` 12-12 03  120.0 0.0 0.0 6.0 1404.1
- `00:49:45` 12-12 04  405.0 0.0 0.0 13.0 1369.2
- `00:49:45` 12-12 05  19.0 0.0 0.0 6.0 1507.1
- `00:49:45` 12-12 06  192.0 0.0 0.0 6.0 946.0
- `00:49:45` 12-12 07  605.0 0.0 0.0 10.0 556.5
- `00:49:45` 12-12 11  37.0 0.0 0.0 3.0 1419.9
- `00:49:45` 12-12 12  30.0 0.0 0.0 2.0 2186.3
- `00:49:45` 12-12 13  43.0 0.0 0.0 10.0 1599.2
- `00:49:45` 12-12 14  1349.0 0.0 0.0 12.0 452.8
- `00:49:45` 12-12 15  1543.0 0.0 0.0 12.0 404.7
- `00:49:45` 12-12 16  2262.0 0.0 0.0 14.0 468.3
- `00:49:45` 12-12 17  1104.0 0.0 0.0 9.0 431.4
- `00:49:45` 12-12 18  625.0 0.0 0.0 12.0 591.4
- `00:49:45` 12-12 19  36.0 0.0 0.0 5.0 100.6
- `00:49:45` 12-12 20  1729.0 0.0 0.0 16.0 4473.4
- `00:49:45` 12-12 21  12851.0 0.0 0.0 19.0 1149.6
- `00:49:45` 12-12 22  1013.0 587.0 0.0 12.0 527.9
- `00:49:45` 12-12 23  0 2603.0 0.0 - -
- `00:49:46` account max concurrent per hour (6 h): [('18', 13.0), ('19', 6.0), ('20', 20.0), ('21', 34.0), ('22', 15.0), ('23', 5.0)]
- `00:49:46` governor stage=NORMAL ledger entries=7; symdir entries: {"lambda:justhodl-symdir": {"anomaly": {"baseline_days": 11, "err": 0, "fn": "justhodl-symdir", "inv": 12245, "kind": "invocations", "limit": {"inv": 3831, "usd": 1.0}, "usd": 0.999}, "applied_at": "2026-12-12T23:07:37.744018+00:00", "before": {"reserved": 30}, "hold_no": 1, "id": "justhodl-symdir", "key": "lambda:justhodl-symdir", "lever": "lambda", "release_after": "2026-12-13T05:07:37.744018+00:00", "restorable": true, "stage": "ANOM", "status": "applied"}}
- `00:49:46` governor released entries for symdir: [{"at": "2026-11-02T15:44:47.324976+00:00", "key": "lambda:justhodl-symdir", "stage": "FREEZE", "status": "restored"}]
- `00:49:46` governor control: mode=enforce exempt_functions=['justhodl-guardrail-notify', 'justhodl-supabase-keepalive', 'justhodl-dr-snapshot'] exempt_prefixes=[]
- `00:49:47` governor log 12-12 01:07 [governor] meter: 1.0 h window, 21 functions ran, fleet $2.44/day; month-to-date top: justhodl-symdir $4.42, justhodl-polygon-bank $2.33, justhodl-eia-bank $1.63
- `00:49:47` symdir log 22:54 REPORT RequestId: 2495e07d-afc5-44b7-800a-7007b059911b	Duration: 428.11 ms	Billed Duration: 429 ms	Memory Size: 6144 MB	Max Memory Used: 2403 MB	
XRAY TraceId: 1-6b1dd0af-32bbc77c7965e7414096c18c	SegmentId: 2a51f170adae602f	Sampled: true
- `00:49:47` symdir log 22:54 REPORT RequestId: adfed904-6bca-4e8c-a184-76e3717e81ad	Duration: 428.79 ms	Billed Duration: 429 ms	Memory Size: 6144 MB	Max Memory Used: 2403 MB	
XRAY TraceId: 1-6b1dd0b1-69d9de7c7063adb849fb25d7	SegmentId: d6517c9205873c1a	Sampled: true
- `00:49:47` symdir log 22:55 START RequestId: e3cfbb30-ce51-4697-9037-66ed4b791429 Version: $LATEST
- `00:49:47` symdir log 22:55 END RequestId: e3cfbb30-ce51-4697-9037-66ed4b791429
- `00:49:47` symdir log 22:55 REPORT RequestId: e3cfbb30-ce51-4697-9037-66ed4b791429	Duration: 219.84 ms	Billed Duration: 220 ms	Memory Size: 6144 MB	Max Memory Used: 2633 MB	
XRAY TraceId: 1-6b1dd0fd-211be8275dcf0040590d7ba0	SegmentId: c8e64cb10aa10452	Sampled: true
- `00:49:47` symdir log 22:55 REPORT RequestId: cfcc1cd6-9a6b-499b-a58c-289266830e70	Duration: 172.40 ms	Billed Duration: 173 ms	Memory Size: 6144 MB	Max Memory Used: 2403 MB	
XRAY TraceId: 1-6b1dd0fe-3eb2bb9c00c0276d6f0905e4	SegmentId: 2e33b804bbfff429	Sampled: true
- `00:49:47` symdir log 22:56 REPORT RequestId: 7af93f75-0479-4445-b992-d707ff908545	Duration: 428.55 ms	Billed Duration: 429 ms	Memory Size: 6144 MB	Max Memory Used: 2633 MB	
XRAY TraceId: 1-6b1dd12a-3e8b49457acc47f914fc805a	SegmentId: 94a3eb406fcd04b6	Sampled: true
- `00:49:47` symdir log 22:56 REPORT RequestId: bfde85f2-2138-4911-8aa6-01716f59c49b	Duration: 429.83 ms	Billed Duration: 430 ms	Memory Size: 6144 MB	Max Memory Used: 2633 MB	
XRAY TraceId: 1-6b1dd13b-1a86a74e4e0040ea1d5e5a45	SegmentId: 865d561ddfcf8022	Sampled: true
- `00:49:47` direct /health -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `00:49:47` direct /series?id=FRED%3AWALCL -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'

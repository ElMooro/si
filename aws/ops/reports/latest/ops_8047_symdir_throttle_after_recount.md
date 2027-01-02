# ops 8047 - series service 429s (read-only)

**Status:** success  
**Duration:** 4.0s  
**Finished:** 2026-12-15T23:46:55+00:00  

## Data

| invocations_24h | reserved | throttles_24h |
|---|---|---|
| 27240.0 | 0 | 8983.0 |

## Log
- `23:46:51` function: state=Active last_update=Successful memory=6144 timeout=900 modified=2026-12-15T22:56:16.000+0000
- `23:46:51` reserved concurrency: 0 (None = unreserved, 0 = held)
- `23:46:51` function urls: [('https://kin3erhrht63e6j7iwbckozy4u0lxsga.lambda-url.us-east-1.on.aws/', 'NONE', 'BUFFERED')]
- `23:46:51` account: limit=1000 unreserved=684
- `23:46:53` hour (UTC)   invocations throttles errors max_concurrent avg_ms
- `23:46:53` 12-14 23  135.0 0.0 0.0 5.0 614.1
- `23:46:53` 12-15 00  51.0 0.0 0.0 4.0 1474.0
- `23:46:53` 12-15 01  1096.0 0.0 0.0 20.0 606.8
- `23:46:53` 12-15 02  475.0 0.0 0.0 24.0 804.8
- `23:46:53` 12-15 03  426.0 0.0 0.0 11.0 531.2
- `23:46:53` 12-15 04  439.0 0.0 0.0 13.0 1133.7
- `23:46:53` 12-15 05  100.0 0.0 0.0 5.0 296.7
- `23:46:53` 12-15 06  139.0 0.0 0.0 4.0 480.9
- `23:46:53` 12-15 07  48.0 0.0 0.0 4.0 117.7
- `23:46:53` 12-15 08  97.0 0.0 0.0 10.0 2099.4
- `23:46:53` 12-15 09  920.0 0.0 0.0 11.0 500.5
- `23:46:53` 12-15 10  42.0 0.0 0.0 4.0 3363.4
- `23:46:53` 12-15 11  42.0 0.0 0.0 3.0 690.5
- `23:46:53` 12-15 12  43.0 0.0 0.0 4.0 605.6
- `23:46:53` 12-15 13  94.0 0.0 0.0 10.0 9887.6
- `23:46:53` 12-15 14  48.0 0.0 0.0 5.0 2144.6
- `23:46:53` 12-15 15  3440.0 0.0 0.0 14.0 737.8
- `23:46:53` 12-15 16  6050.0 0.0 0.0 16.0 2568.6
- `23:46:53` 12-15 17  4572.0 0.0 0.0 16.0 433.6
- `23:46:53` 12-15 18  2470.0 4.0 0.0 29.0 725.6
- `23:46:53` 12-15 19  1615.0 0.0 0.0 13.0 1086.4
- `23:46:53` 12-15 20  1958.0 0.0 0.0 16.0 581.0
- `23:46:53` 12-15 21  1239.0 0.0 0.0 14.0 688.3
- `23:46:53` 12-15 22  1701.0 8979.0 0.0 12.0 4457.0
- `23:46:53` account max concurrent per hour (6 h): [('17', 23.0), ('18', 29.0), ('19', 15.0), ('20', 21.0), ('21', 20.0), ('22', 24.0)]
- `23:46:53` governor stage=NORMAL ledger entries=7; symdir entries: {"lambda:justhodl-symdir": {"applied_at": "2026-12-15T23:19:23.313932+00:00", "before": {"reserved": 30}, "capped_at": "2026-12-15T23:19:23.313932+00:00", "id": "justhodl-symdir", "key": "lambda:justhodl-symdir", "lever": "lambda", "operator_hold": true, "reason": "trigger cap: call justhodl-symdir -> justhodl-tv-bars (daily_called, limit 20000) chain justhodl-symdir", "restorable": true, "stage": "CAP", "status": "applied", "trigger_breach": "breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called"}}
- `23:46:53` governor released entries for symdir: [{"at": "2026-11-02T15:44:47.324976+00:00", "key": "lambda:justhodl-symdir", "stage": "FREEZE", "status": "restored"}]
- `23:46:53` governor control: mode=enforce exempt_functions=['justhodl-guardrail-notify', 'justhodl-supabase-keepalive', 'justhodl-dr-snapshot'] exempt_prefixes=[]
- `23:46:54` governor log 12-15 00:07 [governor] meter: 1.0 h window, 71 functions ran, fleet $6.65/day; month-to-date top: justhodl-symdir $10.97, justhodl-polygon-bank $3.03, justhodl-eia-bank $2.11
- `23:46:54` governor log 12-15 00:08 [governor] meter: reconciled 336.0 h from the 1st, 949 functions ran; month-to-date top: justhodl-symdir $10.97, justhodl-polygon-bank $3.07, justhodl-eia-bank $2.11
- `23:46:54` symdir log 22:05 REPORT RequestId: 4f811e49-791f-4c26-8c11-4298efc18895	Duration: 87.31 ms	Billed Duration: 88 ms	Memory Size: 6144 MB	Max Memory Used: 2414 MB	
XRAY TraceId: 1-6b21b99a-6a41146f115b6844258b4c14	SegmentId: 1a944073bbc78593	Sampled: true
- `23:46:54` symdir log 22:05 REPORT RequestId: d9ddabcc-e9bb-4ed8-8986-dc7e6a7280c2	Duration: 392.35 ms	Billed Duration: 393 ms	Memory Size: 6144 MB	Max Memory Used: 2781 MB	
XRAY TraceId: 1-6b21b9a3-7cb13330003322eb38635b2a	SegmentId: 692429a35864ba0e	Sampled: true
- `23:46:54` symdir log 22:06 REPORT RequestId: e8b04026-4e91-4b2c-a980-a134da6ff7a2	Duration: 285.17 ms	Billed Duration: 286 ms	Memory Size: 6144 MB	Max Memory Used: 224 MB	
XRAY TraceId: 1-6b21b9d1-18c1bf8429d592f53f8b2802	SegmentId: ff1a4883c3c70820	Sampled: true
- `23:46:54` symdir log 22:06 START RequestId: 520f7cec-e388-4290-9b5b-7ac1ea318e97 Version: $LATEST
- `23:46:54` symdir log 22:06 END RequestId: 520f7cec-e388-4290-9b5b-7ac1ea318e97
- `23:46:54` symdir log 22:06 REPORT RequestId: 520f7cec-e388-4290-9b5b-7ac1ea318e97	Duration: 356.78 ms	Billed Duration: 357 ms	Memory Size: 6144 MB	Max Memory Used: 2782 MB	
XRAY TraceId: 1-6b21b9d5-06571c14105552732e1a7f57	SegmentId: 42d5b6f2bcb4a078	Sampled: true
- `23:46:54` symdir log 22:06 REPORT RequestId: 653cea7d-f544-4b08-86db-a9bc78cc2a73	Duration: 289.05 ms	Billed Duration: 290 ms	Memory Size: 6144 MB	Max Memory Used: 2782 MB	
XRAY TraceId: 1-6b21b9e0-14c509b429a7ff7d6e53a76f	SegmentId: 9aa09c9fd713c3ee	Sampled: true
- `23:46:54` symdir log 22:13 START RequestId: 97850b26-8429-4133-b591-9e3d5c434e69 Version: $LATEST
- `23:46:55` direct /health -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `23:46:55` direct /series?id=FRED%3AWALCL -> HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'

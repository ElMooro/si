- `07:40:40` ✗ justhodl-ici-flows: 2 s, version f0efae0a: {"errorMessage": "Official release unavailable; whole response retained", "errorType": "ValueError", "requestId": "673e57ec-6e6e-4517-82e2-ad021fef0c7f", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 19, in lambda_handler\n    result=run(client
- `07:40:41` ✅ justhodl-synthetic-monitor: 4 s, version f0efae0a: {"statusCode": 200, "body": "{\"all_ok\": false, \"page_ok\": 21, \"pages_total\": 26, \"feed_ok\": 4, \"feeds_total\": 4, \"avg_ttfb_ms\": 251, \"duration_s\": 1.23}"}
**Status:** failure  
**Duration:** 49.9s  
**Finished:** 2026-12-24T07:41:27+00:00  

## Data

| engines | failed | waiting |
|---|---|---|
| 5 | ["justhodl-ici-flows"] | [] |

## Log
- `07:41:27` ✅ justhodl-earnings-quality: 49 s, version e19906ca: {"statusCode": 200, "body": "{\"received\": 120, \"aligned\": 109}"}
- `07:41:27` ✅ justhodl-stress-scenarios: 7 s, version 382c2f5c: {"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"ok\": true, \"top_scenario\": {\"key\": \"CHINA_SLOWDOWN\", \"name\": \"China Slowdown / Global Disinflation\", \"probability_pct\": 40.0}, \"s
- `07:41:27` ✅ bea-economic-agent: 1 s, version 48363baf: {"ok": true, "blocks_live": 3}

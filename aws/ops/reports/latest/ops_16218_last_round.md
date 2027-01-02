- `07:13:23` ✅ nasdaq-datalink-agent: 17 s, version f0efae0a: {"published": "data/nasdaq-datalink.json", "status": "PARTIAL", "metrics_ok": 21, "metrics_err": 3}
- `07:13:23` ✅ eia-energy-agent: 10 s, version 382c2f5c: {"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Allow-Methods": "GET, POST, OPTIONS"}, "body": "{\"agent\": \"eia-energy-agent\", \"generate
**Status:** failure  
**Duration:** 126.4s  
**Finished:** 2026-12-24T07:15:12+00:00  

## Data

| engines | failed | waiting |
|---|---|---|
| 8 | ["justhodl-boom-stage"] | [] |

## Log
- `07:13:23` ✅ bea-economic-agent: 1 s, version fca57385: {"ok": true, "blocks_live": 2}
- `07:13:23` ✗ justhodl-boom-stage: 8 s, version f0efae0a: {"errorMessage": "This research date already exists; preserve it unchanged", "errorType": "IntegrityError", "requestId": "f25a011b-8dcf-4432-83b0-df5438d3f133", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 662, in lambda_handler\n    ledger.ap
- `07:13:48` ✅ justhodl-asia-leads: 31 s, version f0efae0a: {"published": true, "contract": "asia-leads-research.v1", "provider_attempts": 21, "portfolio_action": "WAIT", "multiple_head_atomic": false}
- `07:14:27` ✅ justhodl-sovereign-stress: 70 s, version 382c2f5c: {"statusCode": 200, "body": "{\"ok\": true, \"regime\": \"NORMAL\", \"europe_score\": 30.4, \"errors\": 3}"}
- `07:15:05` ✅ justhodl-etf-census: 101 s, version 382c2f5c: {"ok": true, "n": 303}
- `07:15:12` ✅ justhodl-market-machine: 6 s, version 382c2f5c: {"statusCode": 200, "body": "{\"ok\": true, \"composite\": 61.0, \"label\": \"TAILWIND\", \"n_contributors\": 15}"}

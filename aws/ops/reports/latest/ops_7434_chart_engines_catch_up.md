# 7434 - chart engines: one catch-up run after the bank date fix

**Status:** failure  
**Duration:** 365.9s  
**Finished:** 2026-12-11T15:04:48+00:00  

## Log
- `14:58:42` ✅ repo polygon_bankfirst is 2.0.1
## justhodl-campaign-scan

- `14:58:42` deployed AJZhMGhe+bl/ (last_modified 2026-12-11T14:06:44.000+0000)
- `15:02:21` invoke 218s status=200 error=None payload={"statusCode": 200, "key": "data/campaign-scan.json", "bytes": 2443992, "as_of": "2026-12-10", "scanned": 6759, "accumulation": 515, "bottom": 3865, "distribution": 1284, "run_seconds": 216.7, "errors": 0}
- `15:02:21` ✅ data/campaign-scan.json published 2026-12-11T15:02:22+00:00 (before 2026-12-07T04:05:54+00:00)
- `15:02:22` doc: {'version': '1.0.2', 'as_of': '2026-12-10', 'generated_at': '2026-12-11T14:58:44+00:00', 'errors': []}
- `15:02:22` ✅ data/campaign-scan.json is dated the 2026-12-10 session (2026-12-10)
## justhodl-stock-volatility

- `15:02:22` deployed F6Eh3jSCyZjc (last_modified 2026-12-11T14:44:06.000+0000)
- `15:04:39` invoke 137s status=200 error=None payload={"statusCode": 200, "key": "data/stock-volatility.json", "bytes": 2778730, "as_of": "2026-12-10", "scanned": 7493, "stocks": 4305, "etfs": 3188, "median_hv21": 49.49, "run_seconds": 135.9, "errors": 0}
- `15:04:40` ✅ data/stock-volatility.json published 2026-12-11T15:04:40+00:00 (before 2026-12-07T04:08:47+00:00)
- `15:04:40` doc: {'version': '1.0.1', 'as_of': '2026-12-10', 'generated_at': '2026-12-11T15:02:23+00:00', 'errors': []}
- `15:04:40` ✅ data/stock-volatility.json is dated the 2026-12-10 session (2026-12-10)
## justhodl-sector-rotation

- `15:04:40` deployed I85Yp+/uaDEt (last_modified 2026-12-11T14:40:25.000+0000)
- `15:04:47` invoke 6s status=200 error=Unhandled payload={"errorMessage": "Native sector publication failed; inspect reviewed request evidence", "errorType": "RuntimeError", "requestId": "c2f360ca-d537-4601-8728-f73084ef4cdf", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 31, in lambda_handler\n    result=run(client,bucket,event.get('request_id',execution_id),execution_id)\n", "  File \"/var/task/sector_research_store.py\", line 202, in run\n    raise RuntimeError('Native sector publication failed; inspect reviewed request evidence') from None\n"]}
- `15:04:47` ✗ data/sector-rotation.json published 2026-12-07T18:38:32+00:00 (before 2026-12-07T18:38:32+00:00)
- `15:04:48` doc: {'generated_at': '2026-12-07T18:38:20.186762+00:00'}
- `15:04:48` ✗ 1 check(s) failed

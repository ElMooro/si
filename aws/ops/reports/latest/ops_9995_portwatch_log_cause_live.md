# ops 9995 - portwatch says why it stops, then one live run

**Status:** success  
**Duration:** 25.9s  
**Finished:** 2026-12-23T17:10:40+00:00  

## Data

| after_written | before_written | body | chokepoints | errors | function_error | generated_at | ok | seconds | status | te_generated | te_modified | te_n | te_state | te_written |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  | 2026-12-20T11:21:37+00:00 |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  | {"ok": false, "error": "CaptureError", "detail": "Complete provider acquisition failed"} |  |  | None |  |  | 18 | 503 |  |  |  |  |  |
| 2026-12-20T11:21:37+00:00 |  |  | 28 | [] |  | 2026-12-20T11:20:50.979355+00:00 | True |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  | 2026-12-21T02:29:46.173115+00:00 |  | 8936 |  | 2026-12-21T02:29:47+00:00 |
|  |  |  |  |  |  |  |  |  |  |  | 2026-12-22T02:19:39.000+0000 |  | Active |  |

## Log
- `17:10:20` ✅ code in place (1351926 bytes), modified 2026-12-23T17:10:15.000+0000, timeout 600 s, memory 1024 MB
## Earlier failed runs (log lines since Dec 20)

- `17:10:21` 12-20 11:21 [portwatch] layer=Daily_Chokepoints_Data rows=14084 chokepoints=28 metric=n_total worst={'name': 'Cape of Good Hope', 'z': -1.08, 'vs_baseline_pct': -18.2, 'status': 'NORMAL'}
- `17:10:21` 12-20 11:21 REPORT RequestId: 5b6b27b9-e0fc-455a-86ca-c35c04a820ad	Duration: 45830.96 ms	Billed Duration: 46326 ms	Memory Size: 1024 MB	Max Memory Used: 340 MB	Init Duration: 494.51 ms	
XRAY TraceId: 1-6b27ba12-433b411f7455ef7128cb0
## Live run

- `17:10:38` [portwatch] provider data error on PortWatch_ports_database: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6014 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec
- `17:10:38` [industry] import-canary unavailable: Complete provider acquisition failed
- `17:10:38` [portwatch] history save failed: Complete provider acquisition failed
- `17:10:38` PortWatch preserved publication failed: CaptureError: Complete provider acquisition failed
- `17:10:38` REPORT RequestId: 1f31146f-607f-4247-916e-2fc6f89d1f84	Duration: 16774.61 ms	Billed Duration: 17316 ms	Memory Size: 1024 MB	Max Memory Used: 282 MB	Init Duration: 540.88 ms
## te-feed

- `17:10:40` 12-18 02:29 [te-feed] n=8936 swept=0 elapsed=1s
- `17:10:40` ⚠ portwatch did not publish; cause is in the lines above

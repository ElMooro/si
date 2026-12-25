# ops 18404 - port cargo asks the newest day inside a window; live run

**Status:** success  
**Duration:** 70.9s  
**Finished:** 2026-12-25T10:12:29+00:00  

## Data

| body | data_through | function_error | generated_at | ka_metrics_timeout | ka_status | ports | seconds | status | written |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  | 600 | Successful |  |  |  |  |
| {"errorMessage": "Whole provider acquisition failed", "errorType": "CaptureError", "requestId": "d803d18c-e534-4137-a807-aa51eea85db7", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 536, in lambda_handler\n    return cargo_store.run(sys.modules[__name__], event, context)\n", "  File  |  | Unhandled |  |  |  |  | 59 |  |  |
|  | None |  | 2026-12-23T12:54:22.285430+00:00 |  |  | 0 |  | None | 2026-12-23T12:57:56+00:00 |

## Log
- `10:11:24` ✅ port cargo code in place (1380578 bytes), modified 2026-12-25T10:11:19.000+0000
- `10:12:29` [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 400, 'message': 'Cannot perform query. Invalid query parameters.', 'details': ['Unable to perform query. Please check your parameters.']}
- `10:12:29` [ERROR] CaptureError: Whole provider acquisition failed
- `10:12:29` REPORT RequestId: d803d18c-e534-4137-a807-aa51eea85db7	Duration: 58289.36 ms	Billed Duration: 58834 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 544.10 ms
- `10:12:29` ⚠ port cargo did not publish

# ops 18401 - trade nowcast reads CPB's renamed workbook; port cargo and KA metrics live runs

**Status:** success  
**Duration:** 318.1s  
**Finished:** 2026-12-25T10:01:25+00:00  

## Data

| body | bytes | claim_day | claim_written | cpb_period | error | errors | fn | function_error | generated_at | key | ok | seconds | started | status | written |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| {"published": true, "contract": "trade-nowcast-research.v1", "generated_at": "2026-12-25T09:56:14.102777+00:00", "cpb_month": "2026-10", "cpb_series": 88, "provider_attempts": 12, "portfolio_action": "WAIT"} |  |  |  |  |  |  | justhodl-trade-nowcast | None |  |  |  | 13 |  |  |  |
|  | 3774481 |  |  |  |  |  |  |  |  | data/trade-nowcast.json |  |  |  |  | 2026-12-25T09:56:27+00:00 |
|  |  |  |  | 2026-10 |  | [] |  |  | 2026-12-25T09:56:14.102777+00:00 |  | True |  |  |  |  |
| {"errorMessage": "Whole provider acquisition failed", "errorType": "CaptureError", "requestId": "832d9627-cdb2-4a39-904c-abd05b12ec15", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 536, in lambda_handler\n    return cargo_store.run(sys.modules[__name__], event, context)\n", "  File  |  |  |  |  |  |  | justhodl-port-cargo | Unhandled |  |  |  | 59 |  |  |  |
|  | 15116999 |  |  |  |  |  |  |  |  | data/port-cargo.json |  |  |  |  | 2026-12-23T12:57:56+00:00 |
| {"statusCode": 200, "body": "{\"status\": \"refreshed+analyzed\", \"metrics\": 84, \"risk_index\": 41.8, \"grade\": \"?\", \"phase\": \"?\", \"crypto\": \"?\", \"errors\": 0}"} |  |  |  |  |  |  | justhodl-ka-metrics | None |  |  |  | 232 |  |  |  |
|  | 12758 |  |  |  |  |  |  |  |  | data/ka-metrics.json |  |  |  |  | 2026-12-25T10:01:25+00:00 |
|  | 384 |  |  |  |  |  |  |  |  | data/ka-analysis.json |  |  |  |  | 2026-12-25T10:01:25+00:00 |
|  | 83454 |  |  |  |  |  |  |  |  | data/fifx-vol.json |  |  |  |  | 2026-12-24T03:16:59+00:00 |
|  |  | 2026-12-22 | 2026-12-22T21:59:01+00:00 |  |  |  |  |  |  |  |  |  | 2026-12-22T21:51:13.901988+00:00 | complete |  |
|  |  | 2026-12-23 | 2026-12-23T21:59:06+00:00 |  |  |  |  |  |  |  |  |  | 2026-12-23T21:51:13.871294+00:00 | complete |  |
|  |  | 2026-12-24 | 2026-12-24T03:17:00+00:00 |  |  |  |  |  |  |  |  |  | 2026-12-24T03:10:54.155704+00:00 | complete |  |
|  |  | 2026-12-25 |  |  |  |  |  |  |  |  |  |  |  | NoSuchKey |  |
|  | 55515 |  |  |  |  |  |  |  |  | data/boom-stage.json |  |  |  |  | 2026-12-24T03:05:08+00:00 |

## Log
## trade nowcast

- `09:56:13` ✅ justhodl-trade-nowcast code in place (1377815 bytes), modified 2026-12-25T09:56:08.000+0000
- `09:56:26` REPORT RequestId: 0c820afe-7101-4fa6-8696-1f5a112a274c	Duration: 12659.73 ms	Billed Duration: 13077 ms	Memory Size: 512 MB	Max Memory Used: 148 MB	Init Duration: 416.34 ms
## port cargo

- `09:56:33` ✅ justhodl-port-cargo code in place (1380360 bytes), modified 2026-12-25T09:56:27.000+0000
- `09:57:32` [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 400, 'message': 'Cannot perform query. Invalid query parameters.', 'details': ['Unable to perform query. Please check your parameters.']}
- `09:57:32` [ERROR] CaptureError: Whole provider acquisition failed
- `09:57:32` REPORT RequestId: 832d9627-cdb2-4a39-904c-abd05b12ec15	Duration: 58291.02 ms	Billed Duration: 58806 ms	Memory Size: 1536 MB	Max Memory Used: 184 MB	Init Duration: 514.25 ms
## KA metrics

- `10:01:24` REPORT RequestId: 46b4fa8b-9934-43e7-9fb0-1b19cedf59b0	Duration: 231681.46 ms	Billed Duration: 232094 ms	Memory Size: 512 MB	Max Memory Used: 105 MB	Init Duration: 412.18 ms
## FI/FX volatility study

## Boom stage


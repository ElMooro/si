# ops 7152 - cryptoquant and imf-full: their failure lines (paged) and the newest stream's tail (read-only)

**Status:** success  
**Duration:** 3.5s  
**Finished:** 2026-12-02T11:25:41+00:00  

## Data

| cryptoquant_failure_lines_3d | cryptoquant_last_event | imf-full_failure_lines_3d | imf-full_last_event |
|---|---|---|---|
| 9 | 2026-12-01T21:13:50.632000+00:00 | 0 | 2026-11-30T12:10:40.193000+00:00 |

## Log
## justhodl-cryptoquant - failure lines, last 3 days, paged

- `11:25:39` 9 failure line(s) over 4 page(s)
- `11:25:39`   11-29 21:07 [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"auto_recharge":"o'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"accepts":[{"extra"'}, {'metric': 'btc_inflow_top10', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"accepts":[{"extra"'}, {'metric': 'btc_inflow_mean', 'e
## justhodl-cryptoquant - newest stream, last 40 events

- `11:25:39` stream 73eaf3daec4e02a7419215f47713e9 | last event 2026-12-01T21:13:50.632000+00:00
- `11:25:40`   12-01 21:05:06 INIT_START Runtime Version: python:3.12.mainlinev2.v86 Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `11:25:40`   12-01 21:05:07 START RequestId: *** Version: $LATEST
- `11:25:40`   12-01 21:05:10 [derived puell] HTTP Error 403: Forbidden
- `11:25:40`   12-01 21:07:08 [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"accepts":[{"schem'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"error":"CREDIT_EXH'}, {'metric': 'btc_inflow_top10', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payme
- `11:25:40`   12-01 21:07:08 END RequestId: ***
- `11:25:40`   12-01 21:07:08 REPORT RequestId: *** Duration: 121264.63 ms Billed Duration: 121876 ms Memory Size: 1024 MB Max Memory Used: 121 MB Init Duration: 611.25 ms XRAY TraceId: *** SegmentId: 0fb67b68c84d36f6 Sampled: true
- `11:25:40`   12-01 21:08:02 START RequestId: *** Version: $LATEST
- `11:25:40`   12-01 21:08:05 [derived puell] HTTP Error 403: Forbidden
- `11:25:40`   12-01 21:10:02 [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"error":"CREDIT_EX'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"accepts":[{"scheme'}, {'metric': 'btc_inflow_top10', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payme
- `11:25:40`   12-01 21:10:02 END RequestId: ***
- `11:25:40`   12-01 21:10:02 REPORT RequestId: *** Duration: 119970.24 ms Billed Duration: 119971 ms Memory Size: 1024 MB Max Memory Used: 123 MB XRAY TraceId: *** SegmentId: 577e0f95193ee30d Sampled: true
- `11:25:40`   12-01 21:11:49 START RequestId: *** Version: $LATEST
- `11:25:40`   12-01 21:11:52 [derived puell] HTTP Error 403: Forbidden
- `11:25:40`   12-01 21:13:50 [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"accepts":[{"schem'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payment":{"error":"CREDIT_EXH'}, {'metric': 'btc_inflow_top10', 'err': 'HTTP 402 https://api.cryptoquant.*** :: {"payme
- `11:25:40`   12-01 21:13:50 END RequestId: ***
- `11:25:40`   12-01 21:13:50 REPORT RequestId: *** Duration: 120838.83 ms Billed Duration: 120839 ms Memory Size: 1024 MB Max Memory Used: 123 MB XRAY TraceId: *** SegmentId: 357c99fbc40128a5 Sampled: true
## justhodl-imf-full - failure lines, last 3 days, paged

- `11:25:40` 0 failure line(s) over 2 page(s)
## justhodl-imf-full - newest stream, last 40 events

- `11:25:40` stream 26a3732e2243f9a5eb97e5219e0a1c | last event 2026-11-30T12:10:40.193000+00:00
- `11:25:41`   11-30 11:25:19 INIT_START Runtime Version: python:3.12.mainlinev2.v86 Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `11:25:41`   11-30 11:25:19 START RequestId: *** Version: $LATEST
- `11:25:41`   11-30 11:39:29 END RequestId: ***
- `11:25:41`   11-30 11:39:29 REPORT RequestId: *** Duration: 850000.00 ms Billed Duration: 850514 ms Memory Size: 1024 MB Max Memory Used: 627 MB Init Duration: 513.36 ms Status: timeout XRAY TraceId: *** SegmentId: 66166530c7ed8640 Sampled: true
- `11:25:41`   11-30 11:40:33 START RequestId: *** Version: $LATEST
- `11:25:41`   11-30 11:54:42 END RequestId: ***
- `11:25:41`   11-30 11:54:42 REPORT RequestId: *** Duration: 850000.00 ms Billed Duration: 850000 ms Memory Size: 1024 MB Max Memory Used: 527 MB Status: timeout XRAY TraceId: *** SegmentId: 0c92f64030477fe3 Sampled: true
- `11:25:41`   11-30 11:56:30 START RequestId: *** Version: $LATEST
- `11:25:41`   11-30 12:10:40 END RequestId: ***
- `11:25:41`   11-30 12:10:40 REPORT RequestId: *** Duration: 850000.00 ms Billed Duration: 850000 ms Memory Size: 1024 MB Max Memory Used: 627 MB Status: timeout XRAY TraceId: *** SegmentId: 95bebea4879c12dc Sampled: true
- `11:25:41` ✅ read-only; nothing invoked, nothing changed

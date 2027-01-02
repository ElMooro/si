# ops 18405 - port cargo asks the newest day inside a window; live run

**Status:** success  
**Duration:** 165.3s  
**Finished:** 2026-12-25T10:18:19+00:00  

## Data

| body | data_through | function_error | generated_at | ka_metrics_timeout | ka_status | ports | seconds | status | written |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  | 600 | Successful |  |  |  |  |
| {"published": true, "generated_at": "2026-12-25T10:15:45.799065+00:00", "http_attempts": 105, "throttled_retries": 0, "portfolio_action": "WAIT"} |  | None |  |  |  |  | 154 |  |  |
|  | None |  | 2026-12-25T10:15:45.799065+00:00 |  |  | 0 |  | None | 2026-12-25T10:18:19+00:00 |

## Log
- `10:15:39` ✅ port cargo code in place (1380723 bytes), modified 2026-12-25T10:15:34.000+0000
- `10:18:18` [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=7d status=OK gaps=0
- `10:18:18` REPORT RequestId: 599aba07-68c9-4bff-bd22-5c23350d4dc2	Duration: 152996.01 ms	Billed Duration: 153512 ms	Memory Size: 1536 MB	Max Memory Used: 358 MB	Init Duration: 515.62 ms
- `10:18:19` ✅ port cargo published live

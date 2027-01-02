## 1. deploy

**Status:** success  
**Duration:** 24.9s  
**Finished:** 2026-12-17T17:24:32+00:00  

## Log
- `17:24:13` ✅ justhodl-auction-crisis-detector code 1332081 bytes, Successful
## 2. run once

- `17:24:32` ✅ invoke: {"statusCode": 200, "body": "{\"status\": \"ok\", \"elapsed_sec\": 12.85, \"regime\": \"CALM\", \"composite_score\": 12.5, \"n_recent\": 17, \"issuance_anomaly_pct\": 15.5, \"latest_auction_date\": \"2026-12-17\", \"latest_cusip\": \"912797WZ6\", \"hours_since_latest_auction\": 17.4, \"is_new_auction_this_run\": false}"}
## 3. public file

- `17:24:32` generated 2026-12-17T17:24:27.149687+00:00 regime CALM composite 12.5 n_recent_14d 17
- `17:24:32` freshness latest 2026-12-17 supplement {"source": "treasurydirect.gov TA_WS securities/auctioned", "fiscaldata_newest_result": "2026-10-15", "gap_days": 63, "status": "supplemented", "added": 63, "replaced": 4, "dropped": [{"auction_date": "2026-10-20", "cusip": "912797VA2", "security_term": "6-Week"}], "newest_added": "2026-12-17"}
- `17:24:32` quality {"observation_date": "2026-12-17", "publication_date": "2026-12-17T17:24:27.149687+00:00", "frequency": "daily", "freshness_basis": "observation", "status": "fresh", "missing": []}
- `17:24:32`   2026-12-17 8-Week BILL btc 2.81 high 4.245 pd 31.6 ind 61.9 score None
- `17:24:32`   2026-12-17 4-Week BILL btc 2.94 high 4.135 pd 30.5 ind 65.8 score None
- `17:24:32`   2026-12-16 17-Week BILL btc 3.14 high 4.365 pd 30.7 ind 64.2 score None
- `17:24:32`   2026-12-15 6-Week BILL btc 2.88 high 4.135 pd 31.5 ind 64.7 score None
- `17:24:32`   2026-12-14 26-Week BILL btc 2.76 high 4.435 pd 30.9 ind 56.8 score None
- `17:24:32`   2026-12-14 13-Week BILL btc 2.72 high 4.28 pd 38.4 ind 52.3 score None
- `17:24:32` interpretation The legacy heuristic is below its first threshold. A low score does not establish market safety or predict returns.
- `17:24:32` ✅ current auctions scored

## 1. deploy

**Status:** failure  
**Duration:** 25.6s  
**Finished:** 2026-12-17T17:19:17+00:00  

## Log
- `17:18:58` ✅ justhodl-auction-crisis-detector code 1331872 bytes, Successful
## 2. run once

- `17:19:17` ✅ invoke: {"statusCode": 200, "body": "{\"status\": \"ok\", \"elapsed_sec\": 13.77, \"regime\": \"UNAVAILABLE\", \"composite_score\": null, \"n_recent\": 17, \"issuance_anomaly_pct\": null, \"latest_auction_date\": \"2026-12-17\", \"latest_cusip\": \"912797WZ6\", \"hours_since_latest_auction\": 17.3, \"is_new_auction_this_run\": true}"}
## 3. public file

- `17:19:17` generated 2026-12-17T17:19:13.051325+00:00 regime UNAVAILABLE composite None n_recent_14d 17
- `17:19:17` freshness latest 2026-12-17 supplement {"source": "treasurydirect.gov TA_WS securities/auctioned", "fiscaldata_newest_result": "2026-10-15", "gap_days": 63, "status": "supplemented", "added": 63, "replaced": 4, "newest_added": "2026-12-17"}
- `17:19:17` quality {"observation_date": "2026-12-17", "publication_date": "2026-12-17T17:19:13.051325+00:00", "frequency": "daily", "freshness_basis": "observation", "status": "fresh", "missing": []}
- `17:19:17`   2026-12-17 8-Week BILL btc 2.81 high 4.245 pd 31.6 ind 61.9 score None
- `17:19:17`   2026-12-17 4-Week BILL btc 2.94 high 4.135 pd 30.5 ind 65.8 score None
- `17:19:17`   2026-12-16 17-Week BILL btc 3.14 high 4.365 pd 30.7 ind 64.2 score None
- `17:19:17`   2026-12-15 6-Week BILL btc 2.88 high 4.135 pd 31.5 ind 64.7 score None
- `17:19:17`   2026-12-14 26-Week BILL btc 2.76 high 4.435 pd 30.9 ind 56.8 score None
- `17:19:17`   2026-12-14 13-Week BILL btc 2.72 high 4.28 pd 38.4 ind 52.3 score None
- `17:19:17` interpretation Size-weighted auction heuristic unavailable: complete applicable features, accepted-size weights and dated supply comparison are required; incomplete and unsupported observations remain in the window.
- `17:19:17` ✗ still not current

# ops 18610 - daily health status 2026-12-27 (governor status + caps + s3_watch + events since ops 18609, the 01:56 redeploy check, output freshness, fleet-error-monitor, FMP hold; Sunday, day 27 of December; read-only)

**Status:** success  
**Duration:** 17.6s  
**Finished:** 2026-12-27T11:22:20+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | backstop_age_h | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_18609 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | redeploy_landed | redeploy_not_landed | relay_marker_age_h | s3_usd_recent | s3_watch_top | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | symdir_inv_36h | tv-bars_inv_36h | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 0.0 | 13.84 | 295.456 | 389.434 | 400.0 | 6 | 24 | 735 | 41 | {"service-spend": 1} | 1 | 6 | symdir $44.29; polygon-bank $2.44; finra-full $1.83; eia-bank $1.66; outcome-checker $1.22; fmp-walker $1.00 | enforce | 2 | 295.46 | 2 | 187 | 1331 | 23 | 260 | 1801 | 365.01 | alarm-board,best-trades,buy-check,canary-warroom,crisis-scorecard,decision-desk,regime-verdict | none | 11.4 | 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23; 2026-12-24 16.64; 2026-12-25 8.22 | (no writer rows) | NORMAL | 2026-12-25T20:11:26.538047+00:00 | 2026-12-26 | 1551.555 | None | 2026-12-21,2026-12-22,2026-12-23 | 15659 | 0 | 1.9.0 | None |

## Log
## A. governor status

- `11:22:05` version 1.9.0 mode enforce stage NORMAL since 2026-12-25T20:11:26.538047+00:00
- `11:22:05` cap $400.0 (budget) | budget limit $400.0 actual $295.456 forecast $389.434
- `11:22:05` thresholds: {"baseline_usd_day": 13.84, "brake_at": 316.45, "cap": 400.0, "cap_at_risk_even_frozen": false, "days_left": 4.53, "freeze_at": 331.45, "freeze_line_floored": false, "frozen_eom": 325.0, "lag_buffer": 6.92, "mtd": 295.46, "projected_eom": 365.01, "reserve": 68.55, "residual_usd_day": 5.0, "sources": {"budget_actual": 295.456, "ce_mtd": 292.9749}, "steps": [316.45, 321.45, 326.45]}
- `11:22:05` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:22:05` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:22:05` anomaly held (ANOM): none
- `11:22:05` fuse: {"checked_at": "2026-12-27T10:07:37.766419+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.55, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-katlin", 1.18], ["justhodl-fortress", 0.68], ["justhodl-polygon-bank", 0.37], ["justhodl-eia-bank", 0.12], ["justhodl-stock-screener", 0.09], ["justhodl-signal-harvester", 0.04], ["justhodl-fundamental-graphs", 0.01], ["justhodl-buyback-heat", 0.01]]}
- `11:22:05` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 25 functions ran, fleet $1.27/day; month-to-date top: justhodl-symdir $44.29, justhodl-polygon-bank $2.44, justhodl-finra-full $1.83"], "mode": "enforce", "mtd": 296.01, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 13.84, "brake_at": 316.4, "budget_forecast": 389.434, "budget_limit": 400.0, "cap": 400.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 4.54, "freeze_at": 331.4, "freeze_line_floored": false, "frozen_eom": 325.61, "lag_buffer": 6.92, "mtd": 296.01, "projected_eom": 365.71, "reserve": 68.6, "residual_source": "median7", "residual_usd_day": 5.0, "sources": {"budge
- `11:22:05` cadence sentinel: {"checked": 966, "checked_at": "2026-12-27T00:07:37.955014+00:00", "day": "2026-12-27", "errors": [], "violators": []} | fixed entries: 0
- `11:22:05` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:22:05` meter: {"active": 25, "daily": {"2026-12-13": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 9.8e-05], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 2.8e-05], "benzinga-news-agent": [4.0, 4.8e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [6.0, 0.000321], "bond-indices-agent": [7.0, 0.000673], "census-economic-agent": [6.0, 0.000229], "cftc-futures-positioning-agent": [7.0, 0.000162], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.5e-05], "daily-liquidity-report": [1.0, 8.7e-05], "dollar-strength-agent": [7.0, 0.000824], "eia-energy-agent": [1.0, 5.6e-05], "enhanced-repo-agent": [8.0, 7.1e-05], "fedliquidityapi": [9
- `11:22:05` storage: day 2026-12-26 | versioning None | warn_days [] | trip_days None
- `11:22:05` storage last assessment: {"day": "2026-12-25", "delta_gb": 5.24, "delta_objects": 70853, "delta_pct": 0.34, "gb": 1551.555, "level": null, "objects": 14532909, "prev": "2026-12-24", "prev_gb": 1546.316, "reason": "growth +5.2 GB (+0.3%), +70853 objects over 2026-12-25"}
- `11:22:05` S3 line, last 10 days: 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15, 2026-12-23 $9.23, 2026-12-24 $16.64, 2026-12-25 $8.22  (at the Dec 26 run: Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64; #223 says Dec 25 $8.22)
- `11:22:05` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64, Dec 25 $8.22 per #223); lifecycle / archive are Khalid's call
- `11:22:05` ⚠ S3 line $9.23 on 2026-12-23 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64, Dec 25 $8.22 per #223); lifecycle / archive are Khalid's call
- `11:22:05` ⚠ S3 line $16.64 on 2026-12-24 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64, Dec 25 $8.22 per #223); lifecycle / archive are Khalid's call
- `11:22:05` ⚠ S3 line $8.22 on 2026-12-25 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64, Dec 25 $8.22 per #223); lifecycle / archive are Khalid's call
- `11:22:05` service spend 2026-12-21: total $11.23 | Amazon Simple Storage Service $5.94, AWS Lambda $4.36, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:22:05` service spend 2026-12-22: total $16.72 | Amazon Simple Storage Service $10.15, AWS Lambda $5.51, AmazonCloudWatch $0.50, Amazon DynamoDB $0.20, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:22:05` service spend 2026-12-23: total $14.70 | Amazon Simple Storage Service $9.23, AWS Lambda $4.52, AmazonCloudWatch $0.46, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:22:05` service spend 2026-12-24: total $22.12 | Amazon Simple Storage Service $16.64, AWS Lambda $4.21, AmazonCloudWatch $0.71, Amazon DynamoDB $0.15, AWS Cost Explorer $0.14, AWS Secrets Manager $0.12
- `11:22:05` service spend 2026-12-25: total $22.40 | AWS Lambda $13.29, Amazon Simple Storage Service $8.22, AmazonCloudWatch $0.35, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:22:05` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:22:05` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:22:05` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:22:05` storage_selftest live days: {"2026-12-21": {"gb": 1507.851, "objects": 13369926}, "2026-12-22": {"gb": 1523.505, "objects": 13940265}, "2026-12-23": {"gb": 1539.496, "objects": 14380872}, "2026-12-24": {"gb": 1546.316, "objects": 14462056}, "2026-12-25": {"gb": 1551.555, "objects": 14532909}}
- `11:22:05` ⚠ storage_selftest: 3 of the last days read as partial (2026-12-21: partial point for 2026-12-21 (3 of 4 storage types missing) - waiting for the complete day; 2026-12-22: partial point for 2026-12-22 (3 of 4 storage types missing) - waiting for the complete day; 2026-12-23: partial point for 2026-12-23 (3 of 4 storage types missing) - waiting for the complete day)
- `11:22:09` s3_watch (last hour of the bucket access log, priced per writer; holds nothing): {"ok": true, "reason": null, "hours": 1.0, "log_files": 487, "read": 300, "who": [{"kind": "role", "name": "justhodl-eia-bank", "writes": 80, "reads": 545, "usd": 0.0011}, {"kind": "role", "name": "justhodl-signal-harvester", "writes": 58, "reads": 913, "usd": 0.0007}, {"kind": "role", "name": "justhodl-hot-money", "writes": 29, "reads": 756, "usd": 0.0005}, {"kind": "role", "name": "justhodl-katlin", "writes": 0, "reads": 1180, "usd": 0.0005}, {"kind": "role", "name": "justhodl-buyback-heat", "writes": 0, "reads": 1002, "usd": 0.0004}, {"kind": "role", "name": "justhodl-calibration-fleet", "writes": 34, "reads": 51, "usd": 0.0004}, {"kind": "role", "name": "justhodl-fortress", "writes": 0, "reads": 990, "usd": 0.0004}, {"kind": "role", "name": "justhodl-signal-scorecard", "writes": 0, "reads": 1084, "usd": 0.0004}, {"kind": "role", "name": "justhodl-stock-screener", "writes": 0, "reads": 1031, "usd": 0.0004}, {"kind": "role", "name": "justhodl-a2a-bus", "writes": 0, "reads": 717, "usd": 0.0003}, {"kind": "role", "name": "justhodl-debt-due", "writes": 0, "reads": 444, "usd": 0.0002}, {"kind": "role", "name": "justhodl-regime-anomaly", "writes": 0, "reads": 422, "usd": 0.0002}, {"kind": "role", "name": "justhodl-air-cargo", "writes": 28, "reads": 0, "usd": 0.0001}, {"kind": "role", "name": "justhodl-ignition", "writes": 0, "reads": 181, "usd": 0.0001}, {"kind": "role", "name": "
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:22:10` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:22:10` released: {"justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:22:10` month-to-date top 25: symdir $44.29, polygon-bank $2.44, finra-full $1.83, eia-bank $1.66, outcome-checker $1.22, fmp-walker $1.00, data-census $0.90, signal-genealogy $0.87, fmp-bank $0.66, search-library $0.65, thesis-engine $0.61, bank-histories $0.60, katlin $0.60, institutions $0.59, tradingview $0.57, wl-engines $0.56, ecb-deep $0.55, national-stats $0.52, flow-lookthrough $0.51, feed-catalog $0.50
- `11:22:10` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 44.289)]
## C. governor event records since ops 18609 (2026-12-26 11:13 UTC), the relay marker, backstop state, alarm states

- `11:22:10` event records since the Dec 26 run: 1 | kinds {'service-spend': 1} | newest spend-governor/events/20261226T220737.726063Z-service-spend.json
- `11:22:10` relay marker 11.4 h old: 3 relayed keys | {"last_key": "***.726063Z-service-spend.json", "updated": "2026-12-26T23:59:26.164912Z", "issues_opened": 1}
- `11:22:10` spend-governor/backstop.json 0.0 h old: {"checked_at": "2026-12-27T11:20:37.221572+00:00", "closures": 0, "month": "2026-12"}
- `11:22:10` spend-governor/backstop-flow.json 0.7 h old: {"at": "2026-12-27T10:37:38.389106+00:00", "checked_at": "2026-12-27T10:37:38.389106+00:00", "closures": 0, "misses": 0, "month": "2026-12"}
- `11:22:11` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:22:11` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:22:11` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:22:11` alarm justhodl-logs-ingestion-2gb-hour: OK since 2026-10-21 00:19:48.371000+00:00
- `11:22:11` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:22:11` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:22:11` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:22:11` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:22:11` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:22:11` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## C2. the seven functions of the 01:56 Dec 27 failed deploy (403bfbed): did the 02:08 dispatch land them? + tv-bars / symdir invocations by hour

- `11:22:11` alarm-board: LastModified 2026-12-27T02:14:15.000+0000 | state Active | update Successful | Four alarm blocks for the desktop side bar (Treasury auction
- `11:22:11` best-trades: LastModified 2026-12-27T02:14:41.000+0000 | state Active | update Successful | Best trades (data/best-trades.json): today's short list from
- `11:22:11` buy-check: LastModified 2026-12-27T02:15:09.000+0000 | state Active | update Successful | Buy checklist (data/buy-check.json): Khalid's market rules r
- `11:22:11` canary-warroom: LastModified 2026-12-27T02:15:36.000+0000 | state Active | update Successful | Early-Warning War Room 2.0: every canary mechanism on one bo
- `11:22:12` crisis-scorecard: LastModified 2026-12-27T02:16:06.000+0000 | state Active | update Successful | Crisis scorecard (data/crisis-scorecard.json, data/crisis-sc
- `11:22:12` decision-desk: LastModified 2026-12-27T02:16:33.000+0000 | state Active | update Successful | One graded final decision per topic (data/decision-desk.json
- `11:22:12` regime-verdict: LastModified 2026-12-27T02:17:00.000+0000 | state Active | update Successful | One market regime decision (data/regime-verdict.json): risk 
- `11:22:12` all seven updated after 2026-12-27T02:08:00 - the red 01:56 run left nothing behind
- `11:22:13` justhodl-tv-bars last 36 h: 0 invocations in 0 hours with any; no invocation
- `11:22:14` justhodl-symdir last 36 h: 15659 invocations in 29 hours with any; 12-26 04h I150 E0 T0; 12-26 05h I6 E0 T0; 12-26 06h I65 E0 T0; 12-26 07h I80 E0 T0; 12-26 12h I790 E0 T33; 12-26 13h I421 E0 T8; 12-26 14h I495 E0 T4; 12-26 15h I420 E0 T28; 12-26 16h I978 E0 T36; 12-26 17h I1371 E0 T25; 12-26 18h I758 E0 T17; 12-26 19h I416 E0 T24; 12-26 20h I363 E0 T0; 12-26 21h I677 E0 T20; 12-26 22h I1128 E0 T35; 12-26 23h I1975 E0 T24; 12-27 00h I141 E0 T0; 12-27 01h I581 E0 T18; 12-27 02h I239 E0 T14; 12-27 03h I771 E0 T3; 12-27 04h I852 E0 T4; 12-27 05h I610 E0 T10; 12-27 06h I65 E0 T0; 12-27 07h I80 E0 T0
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:22:14` manifest 2026-12-26T15:47:25.948950+00:00 (engine-manifest.v3): 919 engines with data/ keys of 1064 listed, 1801 declared data/ keys
- `11:22:20` outputs by tier: {'FRESH': 1331, 'STALE': 260, 'DEAD': 187, 'MISSING': 23} (Sat Dec 26, ops 18609: fresh 1471, stale 120, dead 187, missing 23 of 1,801 with 919 engines; Fri Dec 25: 1473 / 116 / 186 / 23 of 1,798)
- `11:22:20` SILENT engines - ALL outputs 54 h - 7 d old (Sat Dec 26: 49 - Saturday weeklies, Sunday/Monday set, retired engines, te-feed, miss-detector, gdelt-sentiment; Fri Dec 25: 31): 41
- `11:22:20`   hiring-velocity: 1 output(s) 167-167 h
- `11:22:20`   provider-window-sentinel: 1 output(s) 165-165 h
- `11:22:20`   ma-target-predictor: 1 output(s) 165-165 h
- `11:22:20`   weekly-ai-review: 1 output(s) 165-165 h
- `11:22:20`   meta-improver: 1 output(s) 157-157 h
- `11:22:20`   te-feed: 1 output(s) 153-153 h
- `11:22:20`   fabrication-weekly: 1 output(s) 149-149 h
- `11:22:20`   playbook-engine: 2 output(s) 148-148 h
- `11:22:20`   13f-clone-alpha: 1 output(s) 147-147 h
- `11:22:20`   sec-bulk: 1 output(s) 146-146 h
- `11:22:20`   bis-crossborder: 1 output(s) 145-145 h
- `11:22:20`   seasonality: 1 output(s) 144-144 h
- `11:22:20`   buyback-scanner: 1 output(s) 143-143 h
- `11:22:20`   imf-full: 2 output(s) 143-143 h
- `11:22:20`   index-inclusion: 1 output(s) 142-142 h
- `11:22:20`   methodology-scout: 3 output(s) 129-129 h
- `11:22:20`   strategy-portfolio: 1 output(s) 128-128 h
- `11:22:20`   world-data: 3 output(s) 127-127 h
- `11:22:20`   smart-wake: 1 output(s) 96-96 h
- `11:22:20`   chart-vision: 1 output(s) 91-91 h
- `11:22:20`   bloomberg-v8: 1 output(s) 90-90 h
- `11:22:20`   powell-pivot: 1 output(s) 87-87 h
- `11:22:20`   stealth-flow: 1 output(s) 86-86 h
- `11:22:20`   theme-cascade-backtest: 1 output(s) 84-84 h
- `11:22:20`   inventory-drawdown: 1 output(s) 84-84 h
- `11:22:20`   signal-halflife: 2 output(s) 84-84 h
- `11:22:20`   forced-selling-bounce: 1 output(s) 83-83 h
- `11:22:20`   bagger-engine: 1 output(s) 83-83 h
- `11:22:20`   miss-detector: 1 output(s) 82-82 h
- `11:22:20`   accum-composite: 1 output(s) 82-82 h
- `11:22:20`   distribution-composite: 1 output(s) 82-82 h
- `11:22:20`   fi-census: 2 output(s) 82-82 h
- `11:22:20`   whales: 1 output(s) 81-81 h
- `11:22:20`   gdelt-sentiment: 1 output(s) 80-80 h
- `11:22:20`   nyfed-dealer-survey: 1 output(s) 80-80 h
- `11:22:20`   nasdaq-datalink-agent: 1 output(s) 76-76 h
- `11:22:20`   smart-money-13f: 1 output(s) 76-76 h
- `11:22:20`   etf-census: 2 output(s) 76-76 h
- `11:22:20`   polygon-today: 2 output(s) 61-61 h
- `11:22:20`   institutions: 6 output(s) 60-81 h
- `11:22:20`   stock-xray: 1 output(s) 59-59 h
- `11:22:20` engines with at least one output < 30 h: 735 of 919 (Sat Dec 26: 812 of 919; Fri Dec 25: 812 of 918)
- `11:22:20` DEAD outputs (>= 7 d), oldest first, 187 total (Dec 26: 187, 24 of them retired engines' only; known: the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json, equity-ftd, bond-crisis-analogs, bis/xru, sec-cik-ticker-map (crossed Dec 26); te-feed.json (key 401) crosses on Dec 28):
- `11:22:20` of these, 24 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:22:20`   data/feedback-summary.json: 5687 h (236.9 d)
- `11:22:20`   data/user-watchlist.json: 5612 h (233.8 d)
- `11:22:20`   data/user-trades-stats.json: 5612 h (233.8 d)
- `11:22:20`   data/user-trades.json: 5612 h (233.8 d)
- `11:22:20`   data/carry-surface/alert-history.json: 4939 h (205.8 d)
- `11:22:20`   data/_alerts/convergence-radar-alerted.json: 4766 h (198.6 d)
- `11:22:20`   data/quiver-congress-cache.json: 4437 h (184.9 d)
- `11:22:20`   data/_cache/chokepoint-irreplaceability.json: 4268 h (177.8 d)
- `11:22:20`   data/khalid-config.json: 3983 h (166.0 d)
- `11:22:20`   data/_state/fleet-integrity-baseline.json: 3549 h (147.9 d)
- `11:22:20`   data/ecb-confidence.json: 3520 h (146.7 d)
- `11:22:20`   data/audit/inventory.json: 3470 h (144.6 d)
- `11:22:20`   data/calibration-snapshot.json: 3470 h (144.6 d)
- `11:22:20`   data/asymmetric-scorer.json: 3470 h (144.6 d)
- `11:22:20`   data/a2a/decisions.json: 3469 h (144.5 d)
- `11:22:20`   data/a2a/patches.json: 3464 h (144.3 d)
- `11:22:20`   data/a2a/cli-sessions.json: 3448 h (143.7 d)
- `11:22:20`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3442 h (143.4 d)
- `11:22:20`   data/macro-frontrun-sniffer-history.json: 3442 h (143.4 d)
- `11:22:20`   data/_state/d1-classification-cache.json: 3438 h (143.3 d)
- `11:22:20`   data/_state/d1-scan-cursor.json: 3438 h (143.3 d)
- `11:22:20`   data/audit/approvals.json: 3436 h (143.2 d)
- `11:22:20`   data/_alerts/frontrun-sniffer-alert-state.json: 3430 h (142.9 d)
- `11:22:20`   data/frontrun-sniffer-history.json: 3430 h (142.9 d)
- `11:22:20`   data/auction-crisis-alert-state.json: 3429 h (142.9 d)
- `11:22:20`   data/divergence-interpreted-state.json: 3427 h (142.8 d)
- `11:22:20`   data/a2a/threads/0805201645.json: 3424 h (142.7 d)
- `11:22:20`   data/a2a/registry.json: 3405 h (141.9 d)
- `11:22:20`   data/a2a/tasks.json: 3405 h (141.9 d)
- `11:22:20`   data/a2a/stalled.json: 3403 h (141.8 d)
- `11:22:20`   data/_state/fred-categories.json: 3347 h (139.5 d)
- `11:22:20`   data/warm/oecd/flow-triplets.json.gz: 3320 h (138.3 d)
- `11:22:20`   data/warm/portwatch/layer-choice.json: 3301 h (137.5 d)
- `11:22:20`   data/warm/archived-fred/_index.json: 3224 h (134.3 d)
- `11:22:20`   data/tv-bars-status.json: 3215 h (134.0 d)
- `11:22:20`   data/warm/tv-bars/_index.json: 3215 h (134.0 d)
- `11:22:20`   data/warm/tv-bars/_state.json: 3215 h (134.0 d)
- `11:22:20`   data/warm/nyfed-research/_manifest.json: 3186 h (132.7 d)
- `11:22:20`   data/providers/tape/cvd-daily.json: 3153 h (131.4 d)
- `11:22:20`   data/providers/finra/shortvol.json: 3153 h (131.4 d)
- `11:22:20`   data/tape-truth.json: 3153 h (131.4 d)
- `11:22:20`   data/industry-case.json: 3151 h (131.3 d)
- `11:22:20`   data/floor-audit/config.json: 3105 h (129.4 d)
- `11:22:20`   data/warm/worldbank-full/catalog.json.gz: 3010 h (125.4 d)
- `11:22:20`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2983 h (124.3 d)
- `11:22:20`   data/tv-sources.json: 2975 h (124.0 d)
- `11:22:20`   data/macro-frontrun-sniffer.json: 2626 h (109.4 d)
- `11:22:20`   data/frontrun-sniffer.json: 2626 h (109.4 d)
- `11:22:20`   data/portfolio-manager-brief.json: 2620 h (109.2 d)
- `11:22:20`   data/wealth-plan-snapshot.json: 2614 h (108.9 d)
- `11:22:20`   data/alert-history.json: 2611 h (108.8 d)
- `11:22:20`   data/fomc-calibration.json: 2486 h (103.6 d)
- `11:22:20`   data/history/lev-etf-tilt.json: 2419 h (100.8 d)
- `11:22:20`   data/config/nyfed-pd-spec.json: 2417 h (100.7 d)
- `11:22:20`   data/providers/h41/WLRRAFOIAL.json: 2402 h (100.1 d)
- `11:22:20`   data/composite-snapshots.json: 2400 h (100.0 d)
- `11:22:20`   data/ath.json: 2395 h (99.8 d)
- `11:22:20`   data/auction-tenor-signals.json: 2391 h (99.6 d)
- `11:22:20`   data/credit-stress-history.json: 2389 h (99.5 d)
- `11:22:20`   data/insider-aggregate-history.json: 2389 h (99.5 d)
- `11:22:20` outputs that crossed the 7-day line since the Dec 26 run (7-8 d old): 2
- `11:22:20`   data/warm/early-warning/bankruptcies.json.gz: 7.3 d
- `11:22:20`   data/edge-discovery-graduated.json: 7.0 d
- `11:22:20` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:22:20` data/_fleet-monitor.json 8.9 h old: version 1.3.1 | at 2026-12-27T02:29:57.663421+00:00 | 2 finding(s)
- `11:22:20`   {"lambda": "justhodl-symdir", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 250, "errors": 0, "throttles": 14, "error_rate_pct": 0.0}
- `11:22:20`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 5678, "inflight": 0, "total": 5678}}
- `11:22:20` data/warm/fmp/manifest.json 11.7 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:22:20` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:22:20` alarms_in_alarm: none
- `11:22:20` anomaly_held: 0
- `11:22:20` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:22:20` backstop_age_h: 0.0
- `11:22:20` baseline_usd_day: 13.84
- `11:22:20` budget_actual: 295.456
- `11:22:20` budget_forecast: 389.434
- `11:22:20` cap: 400.0
- `11:22:20` capped: 6
- `11:22:20` dead_retired: 24
- `11:22:20` engines_fresh: 735
- `11:22:20` engines_missed_two_slots: 41
- `11:22:20` event_kinds: {"service-spend": 1}
- `11:22:20` events_since_18609: 1
- `11:22:20` held_total: 6
- `11:22:20` meter_top: symdir $44.29; polygon-bank $2.44; finra-full $1.83; eia-bank $1.66; outcome-checker $1.22; fmp-walker $1.00
- `11:22:20` mode: enforce
- `11:22:20` monitor_findings: 2
- `11:22:20` mtd: 295.46
- `11:22:20` newly_dead: 2
- `11:22:20` out_dead: 187
- `11:22:20` out_fresh: 1331
- `11:22:20` out_missing: 23
- `11:22:20` out_stale: 260
- `11:22:20` outputs: 1801
- `11:22:20` projected_eom: 365.01
- `11:22:20` redeploy_landed: alarm-board,best-trades,buy-check,canary-warroom,crisis-scorecard,decision-desk,regime-verdict
- `11:22:20` redeploy_not_landed: none
- `11:22:20` relay_marker_age_h: 11.4
- `11:22:20` s3_usd_recent: 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23; 2026-12-24 16.64; 2026-12-25 8.22
- `11:22:20` s3_watch_top: (no writer rows)
- `11:22:20` stage: NORMAL
- `11:22:20` stage_since: 2026-12-25T20:11:26.538047+00:00
- `11:22:20` storage_day: 2026-12-26
- `11:22:20` storage_last_gb: 1551.555
- `11:22:20` storage_last_level: None
- `11:22:20` storage_live_partial_days: 2026-12-21,2026-12-22,2026-12-23
- `11:22:20` symdir_inv_36h: 15659
- `11:22:20` tv-bars_inv_36h: 0
- `11:22:20` version: 1.9.0
- `11:22:20` versioning: None
- `11:22:20` ✅ daily health status read; nothing changed (stage NORMAL, MTD $295.456, forecast $389.434, CAP 6, ANOM 0, fresh outputs 1331 of 1801)

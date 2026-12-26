# ops 18609 - daily health status 2026-12-26 (governor status + caps + s3_watch + events since ops 18500, #221 breach record, output freshness, fleet-error-monitor, FMP hold; Saturday, day 26 of December; read-only)

**Status:** success  
**Duration:** 12.0s  
**Finished:** 2026-12-26T11:21:29+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | backstop_age_h | baseline_usd_day | breach_221_function | breach_221_recorded_at | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_18500 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | s3_watch_top | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | symdir_inv_36h | tv-bars_inv_36h | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 1.3 | 13.84 | unknown-function | 2026-12-26T01:44:01.728401+00:00 | 281.036 | 404.205 | 400.0 | 6 | 24 | 812 | 49 | {"fuse": 1, "anomaly": 2, "anomaly-release": 2, "restore": 1, "service-spend": 1, "trigger-breach": 1} | 8 | 6 | symdir $43.71; polygon-bank $2.35; finra-full $1.83; eia-bank $1.60; outcome-checker $1.22; fmp-walker $0.96 | enforce | 2 | 281.04 | 1 | 187 | 1471 | 23 | 120 | 1801 | 364.43 | 8.7 | 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23; 2026-12-24 16.64 | (no writer rows) | NORMAL | 2026-12-25T20:11:26.538047+00:00 | 2026-12-25 | 1546.316 | None | 2026-12-20,2026-12-21,2026-12-22,2026-12-23 | 48578 | 0 | 1.9.0 | None |

## Log
## A. governor status

- `11:21:19` version 1.9.0 mode enforce stage NORMAL since 2026-12-25T20:11:26.538047+00:00
- `11:21:19` cap $400.0 (budget) | budget limit $400.0 actual $281.036 forecast $404.205
- `11:21:19` thresholds: {"baseline_usd_day": 13.84, "brake_at": 315.66, "cap": 400.0, "cap_at_risk_even_frozen": false, "days_left": 5.53, "freeze_at": 330.66, "freeze_line_floored": false, "frozen_eom": 311.38, "lag_buffer": 6.92, "mtd": 281.04, "projected_eom": 364.43, "reserve": 69.34, "residual_usd_day": 4.24, "sources": {"budget_actual": 281.036, "ce_mtd": 281.0356}, "steps": [315.66, 320.66, 325.66]}
- `11:21:19` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:21:19` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:21:19` anomaly held (ANOM): none
- `11:21:19` fuse: {"checked_at": "2026-12-26T11:07:37.838775+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 1.15, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-polygon-bank", 0.37], ["justhodl-eia-bank", 0.24], ["justhodl-cycle-features", 0.16], ["justhodl-signal-scorecard", 0.12], ["justhodl-value-bands", 0.07], ["justhodl-debt-due", 0.05], ["justhodl-snb", 0.05], ["justhodl-apac-leadlag", 0.04]]}
- `11:21:19` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 26 functions ran, fleet $1.15/day; month-to-date top: justhodl-symdir $43.71, justhodl-polygon-bank $2.35, justhodl-finra-full $1.83"], "mode": "enforce", "mtd": 285.54, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 13.84, "brake_at": 315.62, "budget_forecast": 404.205, "budget_limit": 400.0, "cap": 400.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 5.54, "freeze_at": 330.62, "freeze_line_floored": false, "frozen_eom": 315.91, "lag_buffer": 6.92, "mtd": 285.54, "projected_eom": 369.06, "reserve": 69.38, "residual_source": "median7", "residual_usd_day": 4.24, "sources": {"b
- `11:21:19` cadence sentinel: {"checked": 966, "checked_at": "2026-12-26T00:07:37.805191+00:00", "day": "2026-12-26", "errors": [], "violators": []} | fixed entries: 0
- `11:21:19` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:21:19` meter: {"active": 26, "daily": {"2026-12-12": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.000111], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [10.0, 3.6e-05], "benzinga-news-agent": [8.0, 8.9e-05], "bls-employment-api-v2": [1.0, 3.7e-05], "bls-labor-agent": [6.0, 0.000395], "bond-indices-agent": [7.0, 0.000254], "census-economic-agent": [6.0, 0.000187], "cftc-futures-positioning-agent": [9.0, 0.000186], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.1e-05], "daily-liquidity-report": [1.0, 3.9e-05], "dollar-strength-agent": [9.0, 0.000655], "eia-energy-agent": [1.0, 6.5e-05], "enhanced-repo-agent": [8.0, 3.7e-05], "fedliquidityapi": 
- `11:21:19` storage: day 2026-12-25 | versioning None | warn_days [] | trip_days None
- `11:21:19` storage last assessment: {"day": "2026-12-24", "delta_gb": 6.82, "delta_objects": 81184, "delta_pct": 0.44, "gb": 1546.316, "level": null, "objects": 14462056, "prev": "2026-12-23", "prev_gb": 1539.496, "reason": "growth +6.8 GB (+0.4%), +81184 objects over 2026-12-24"}
- `11:21:19` S3 line, last 10 days: 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15, 2026-12-23 $9.23, 2026-12-24 $16.64  (at the Dec 25 run: Dec 21 $5.94, Dec 22 $10.15, Dec 23 $9.23; #220 says Dec 24 $16.64)
- `11:21:19` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64 per #220); lifecycle / archive are Khalid's call
- `11:21:19` ⚠ S3 line $9.23 on 2026-12-23 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64 per #220); lifecycle / archive are Khalid's call
- `11:21:19` ⚠ S3 line $16.64 on 2026-12-24 - above the $6 line (Dec 22 $10.15, Dec 23 $9.23, Dec 24 $16.64 per #220); lifecycle / archive are Khalid's call
- `11:21:19` service spend 2026-12-20: total $11.29 | AWS Lambda $5.27, Amazon Simple Storage Service $5.09, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:21:19` service spend 2026-12-21: total $11.23 | Amazon Simple Storage Service $5.94, AWS Lambda $4.36, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:21:19` service spend 2026-12-22: total $16.72 | Amazon Simple Storage Service $10.15, AWS Lambda $5.51, AmazonCloudWatch $0.50, Amazon DynamoDB $0.20, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:21:19` service spend 2026-12-23: total $14.70 | Amazon Simple Storage Service $9.23, AWS Lambda $4.52, AmazonCloudWatch $0.46, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:21:19` service spend 2026-12-24: total $22.12 | Amazon Simple Storage Service $16.64, AWS Lambda $4.21, AmazonCloudWatch $0.71, Amazon DynamoDB $0.15, AWS Cost Explorer $0.14, AWS Secrets Manager $0.12
- `11:21:19` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:21:19` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:21:20` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:21:20` storage_selftest live days: {"2026-12-20": {"gb": 1499.538, "objects": 13256878}, "2026-12-21": {"gb": 1507.851, "objects": 13369926}, "2026-12-22": {"gb": 1523.505, "objects": 13940265}, "2026-12-23": {"gb": 1539.496, "objects": 14380872}, "2026-12-24": {"gb": 1546.316, "objects": 14462056}}
- `11:21:20` ⚠ storage_selftest: 4 of the last days read as partial (2026-12-20: partial point for 2026-12-20 (3 of 4 storage types missing) - waiting for the complete day; 2026-12-21: partial point for 2026-12-21 (3 of 4 storage types missing) - waiting for the complete day; 2026-12-22: partial point for 2026-12-22 (3 of 4 storage types missing) - waiting for the complete day; 2026-12-23: partial point for 2026-12-23 (3 of 4 storage types missing) - waiting for the complete day)
- `11:21:25` s3_watch (last hour of the bucket access log, priced per writer; holds nothing): {"ok": true, "reason": null, "hours": 1.0, "log_files": 452, "read": 300, "who": [{"kind": "user", "name": "github-actions-justhodl", "writes": 928, "reads": 360, "usd": 0.0048}, {"kind": "role", "name": "justhodl-hot-money", "writes": 91, "reads": 746, "usd": 0.001}, {"kind": "role", "name": "justhodl-signal-harvester", "writes": 146, "reads": 781, "usd": 0.001}, {"kind": "role", "name": "justhodl-a2a-bus", "writes": 0, "reads": 1425, "usd": 0.0006}, {"kind": "role", "name": "justhodl-stock-screener", "writes": 0, "reads": 1321, "usd": 0.0005}, {"kind": "role", "name": "justhodl-cycle-features", "writes": 57, "reads": 0, "usd": 0.0004}, {"kind": "role", "name": "justhodl-global-flows", "writes": 34, "reads": 0, "usd": 0.0004}, {"kind": "role", "name": "justhodl-signal-scorecard", "writes": 0, "reads": 1093, "usd": 0.0004}, {"kind": "role", "name": "justhodl-buyback-heat", "writes": 0, "reads": 807, "usd": 0.0003}, {"kind": "role", "name": "justhodl-eia-bank", "writes": 16, "reads": 400, "usd": 0.0003}, {"kind": "role", "name": "justhodl-debt-due", "writes": 0, "reads": 419, "usd": 0.0002}, {"kind": "role", "name": "justhodl-regime-anomaly", "writes": 0, "reads": 400, "usd": 0.0002}, {"kind": "role", "name": "justhodl-value-bands", "writes": 0, "reads": 421, "usd": 0.0002}, {"kind": "role", "name": "justhodl-analytics-snapshot", "writes": 0, "reads": 230, "usd": 0.0001}, {"kind
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:21:25` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:21:25` released: {"justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:21:25` month-to-date top 25: symdir $43.71, polygon-bank $2.35, finra-full $1.83, eia-bank $1.60, outcome-checker $1.22, fmp-walker $0.96, data-census $0.89, signal-genealogy $0.85, fmp-bank $0.63, search-library $0.63, institutions $0.59, bank-histories $0.58, thesis-engine $0.58, tradingview $0.55, katlin $0.55, wl-engines $0.53, ecb-deep $0.53, feed-catalog $0.50, national-stats $0.49, flow-lookthrough $0.49
- `11:21:25` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 43.711)]
## C. governor event records since ops 18500 (2026-12-25 11:13 UTC), the relay marker, backstop state, alarm states, the #221 breach record

- `11:21:25` event records since the Dec 25 run: 8 | kinds {'fuse': 1, 'anomaly': 2, 'anomaly-release': 2, 'restore': 1, 'service-spend': 1, 'trigger-breach': 1} | newest spend-governor/events/20261226T020737.654618Z-trigger-breach.json
- `11:21:25`   20261225T140737.777864Z-fuse.json
- `11:21:25`   20261225T171359.541286Z-anomaly.json
- `11:21:25`   20261225T171400.275163Z-anomaly-release.json
- `11:21:25`   20261225T171401.197320Z-anomaly.json
- `11:21:25`   20261225T171401.704853Z-anomaly-release.json
- `11:21:25`   20261225T201126.538047Z-restore.json
- `11:21:25`   20261226T020737.654618Z-trigger-breach.json
- `11:21:25` ⚠ non-service records since the Dec 25 run: {'fuse': 1, 'anomaly': 2, 'anomaly-release': 2, 'restore': 1, 'trigger-breach': 1} - governor-alerts relayed #214 (symdir fuse), #215-#218 (canary selftests), #219 (restore), #221 (trigger breach, unknown-function -> tv-bars); anything else here is new - read the listing above
- `11:21:25` relay marker 8.7 h old: 3 relayed keys | {"last_key": "***.654618Z-trigger-breach.json", "updated": "2026-12-26T02:36:49.455932Z", "issues_opened": 1}
- `11:21:25` spend-governor/backstop.json 1.3 h old: {"checked_at": "2026-12-26T10:03:21.572657+00:00", "closures": 0, "month": "2026-12"}
- `11:21:25` spend-governor/backstop-flow.json 0.7 h old: {"at": "2026-12-26T10:37:38.416727+00:00", "checked_at": "2026-12-26T10:37:38.416727+00:00", "closures": 0, "misses": 0, "month": "2026-12"}
- `11:21:25` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:21:25` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:21:25` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:21:25` alarm justhodl-logs-ingestion-2gb-hour: OK since 2026-10-21 00:19:48.371000+00:00
- `11:21:25` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:21:25` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:21:25` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:21:25` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:21:25` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:21:25` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## C2. the #221 breach record (trigger ledger, read-only) and tv-bars / symdir invocations by hour

- `11:21:26` breach breach#20261226#unknown-function#justhodl-tv-bars#max_calls_per_chain: status applied | recorded at 2026-12-26T01:44:01.728401+00:00 by function 'unknown-function' (guard 2.0.0) | kind call | rule max_calls_per_chain | limit 3000 observed 3001 | hold ['unknown-function']
- `11:21:26` breach lineage: {"id": "unknown-function-83042776fa", "root": "unknown-function", "hop": 0, "path": ["unknown-function"], "self_hop": 0, "n": 0}
- `11:21:26` reading: 'unknown-function' is chain_guard.function_name() outside Lambda (no AWS_LAMBDA_FUNCTION_NAME) - the GitHub runner. A synchronous-call chain of 3001 admissions toward tv-bars from the runner; the watchlists-lab branch ran lab/run.py (symdir source imported, raw invoke stubbed to raise) at 01:36-01:50 Dec 26 - admit() counts before the invoke, so a read that starts nothing still writes the breach. Held: nothing real (no such function).
- `11:21:26` ledger counter called#justhodl-tv-bars#20261226: {"expires_at": "1798508431", "n": "6001"}
- `11:21:26` ledger counter called#justhodl-tv-bars#20261225: {"expires_at": "1798416000", "n": "3751"}
- `11:21:26` justhodl-tv-bars last 36 h: 0 invocations in 0 hours with any; no invocation
- `11:21:27` justhodl-symdir last 36 h: 48578 invocations in 28 hours with any; 12-25 03h I2761 E0 T0; 12-25 04h I154 E0 T0; 12-25 05h I6928 E0 T0; 12-25 06h I191 E0 T0; 12-25 07h I2524 E0 T0; 12-25 08h I231 E0 T0; 12-25 09h I1611 E0 T0; 12-25 10h I310 E0 T0; 12-25 11h I10097 E0 T0; 12-25 12h I5868 E21 T2167; 12-25 13h I6189 E69 T1221; 12-25 14h I418 E18 T6252; 12-25 20h I1636 E0 T155; 12-25 21h I400 E0 T1; 12-25 22h I447 E0 T44; 12-25 23h I623 E0 T16; 12-26 00h I173 E0 T8; 12-26 01h I78 E0 T2; 12-26 02h I314 E0 T7; 12-26 03h I1039 E0 T14; 12-26 04h I150 E0 T0; 12-26 05h I6 E0 T0; 12-26 06h I65 E0 T0; 12-26 07h I80 E0 T0
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:21:27` manifest 2026-12-26T00:00:39.393753+00:00 (engine-manifest.v3): 919 engines with data/ keys of 1064 listed, 1801 declared data/ keys
- `11:21:29` outputs by tier: {'FRESH': 1471, 'STALE': 120, 'DEAD': 187, 'MISSING': 23} (Fri Dec 25, ops 18500: fresh 1473, stale 116, dead 186, missing 23 of 1,798 with 918 engines; Thu Dec 24: 1510 / 71 / 184 / 23 of 1,788)
- `11:21:29` SILENT engines - ALL outputs 54 h - 7 d old (Fri Dec 25: 31 - weeklies, retired engines, te-feed; Thu Dec 24: 31): 49
- `11:21:29` ⚠ 49 engines silent two daily slots on a Saturday morning (Fri Dec 25 read 31; the Christmas half-session and the Dec 25 16:53-20:11 fuse/lock add to it) - check the list below for a daily engine that stopped
- `11:21:29`   base-rates: 1 output(s) 165-165 h
- `11:21:29`   beaters-grader: 1 output(s) 164-164 h
- `11:21:29`   forward-returns: 1 output(s) 152-152 h
- `11:21:29`   symbol-dictionary: 1 output(s) 150-150 h
- `11:21:29`   xbrl-fundamentals: 2 output(s) 149-149 h
- `11:21:29`   spx-history: 1 output(s) 147-147 h
- `11:21:29`   gsi-calibrator: 1 output(s) 146-146 h
- `11:21:29`   jsi-calibrator: 1 output(s) 146-146 h
- `11:21:29`   gsi-horizons: 1 output(s) 146-146 h
- `11:21:29`   signal-orthogonality: 1 output(s) 146-146 h
- `11:21:29`   edge-discovery: 2 output(s) 144-144 h
- `11:21:29`   hiring-velocity: 1 output(s) 143-143 h
- `11:21:29`   provider-window-sentinel: 1 output(s) 141-141 h
- `11:21:29`   ma-target-predictor: 1 output(s) 141-141 h
- `11:21:29`   weekly-ai-review: 1 output(s) 141-141 h
- `11:21:29`   meta-improver: 1 output(s) 133-133 h
- `11:21:29`   te-feed: 1 output(s) 129-129 h
- `11:21:29`   fabrication-weekly: 1 output(s) 125-125 h
- `11:21:29`   playbook-engine: 2 output(s) 124-124 h
- `11:21:29`   13f-clone-alpha: 1 output(s) 123-123 h
- `11:21:29`   sec-bulk: 1 output(s) 122-122 h
- `11:21:29`   bis-crossborder: 1 output(s) 121-121 h
- `11:21:29`   seasonality: 1 output(s) 120-120 h
- `11:21:29`   buyback-scanner: 1 output(s) 119-119 h
- `11:21:29`   imf-full: 2 output(s) 119-119 h
- `11:21:29`   index-inclusion: 1 output(s) 118-118 h
- `11:21:29`   methodology-scout: 3 output(s) 105-105 h
- `11:21:29`   strategy-portfolio: 1 output(s) 104-104 h
- `11:21:29`   world-data: 3 output(s) 103-103 h
- `11:21:29`   smart-wake: 1 output(s) 72-72 h
- `11:21:29`   chart-vision: 1 output(s) 67-67 h
- `11:21:29`   bloomberg-v8: 1 output(s) 66-66 h
- `11:21:29`   powell-pivot: 1 output(s) 63-63 h
- `11:21:29`   stealth-flow: 1 output(s) 62-62 h
- `11:21:29`   theme-cascade-backtest: 1 output(s) 60-60 h
- `11:21:29`   inventory-drawdown: 1 output(s) 60-60 h
- `11:21:29`   signal-halflife: 2 output(s) 60-60 h
- `11:21:29`   forced-selling-bounce: 1 output(s) 59-59 h
- `11:21:29`   spx-beaters: 1 output(s) 59-59 h
- `11:21:29`   alpha-calibrator: 2 output(s) 59-59 h
- `11:21:29`   bagger-engine: 1 output(s) 59-59 h
- `11:21:29`   miss-detector: 1 output(s) 58-58 h
- `11:21:29`   accum-composite: 1 output(s) 58-58 h
- `11:21:29`   brain-compiler: 1 output(s) 58-58 h
- `11:21:29`   distribution-composite: 1 output(s) 58-58 h
- `11:21:29`   fi-census: 2 output(s) 58-58 h
- `11:21:29`   whales: 1 output(s) 57-57 h
- `11:21:29`   gdelt-sentiment: 1 output(s) 56-56 h
- `11:21:29`   nyfed-dealer-survey: 1 output(s) 56-56 h
- `11:21:29` engines with at least one output < 30 h: 812 of 919 (Fri Dec 25: 812 of 918; Thu Dec 24: 831 of 915)
- `11:21:29` DEAD outputs (>= 7 d), oldest first, 187 total (Dec 25: 186, 24 of them retired engines' only; known: the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json, equity-ftd, bond-crisis-analogs, bis/xru (crossed Dec 25); te-feed.json (key 401) crosses on Dec 28):
- `11:21:29` of these, 24 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:21:29`   data/feedback-summary.json: 5663 h (235.9 d)
- `11:21:29`   data/user-watchlist.json: 5588 h (232.8 d)
- `11:21:29`   data/user-trades-stats.json: 5588 h (232.8 d)
- `11:21:29`   data/user-trades.json: 5588 h (232.8 d)
- `11:21:29`   data/carry-surface/alert-history.json: 4915 h (204.8 d)
- `11:21:29`   data/_alerts/convergence-radar-alerted.json: 4742 h (197.6 d)
- `11:21:29`   data/quiver-congress-cache.json: 4413 h (183.9 d)
- `11:21:29`   data/_cache/chokepoint-irreplaceability.json: 4244 h (176.8 d)
- `11:21:29`   data/khalid-config.json: 3959 h (165.0 d)
- `11:21:29`   data/_state/fleet-integrity-baseline.json: 3525 h (146.9 d)
- `11:21:29`   data/ecb-confidence.json: 3496 h (145.7 d)
- `11:21:29`   data/audit/inventory.json: 3446 h (143.6 d)
- `11:21:29`   data/calibration-snapshot.json: 3446 h (143.6 d)
- `11:21:29`   data/asymmetric-scorer.json: 3446 h (143.6 d)
- `11:21:29`   data/a2a/decisions.json: 3445 h (143.5 d)
- `11:21:29`   data/a2a/patches.json: 3440 h (143.3 d)
- `11:21:29`   data/a2a/cli-sessions.json: 3424 h (142.7 d)
- `11:21:29`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3418 h (142.4 d)
- `11:21:29`   data/macro-frontrun-sniffer-history.json: 3418 h (142.4 d)
- `11:21:29`   data/_state/d1-classification-cache.json: 3414 h (142.3 d)
- `11:21:29`   data/_state/d1-scan-cursor.json: 3414 h (142.3 d)
- `11:21:29`   data/audit/approvals.json: 3412 h (142.2 d)
- `11:21:29`   data/_alerts/frontrun-sniffer-alert-state.json: 3406 h (141.9 d)
- `11:21:29`   data/frontrun-sniffer-history.json: 3406 h (141.9 d)
- `11:21:29`   data/auction-crisis-alert-state.json: 3405 h (141.9 d)
- `11:21:29`   data/divergence-interpreted-state.json: 3403 h (141.8 d)
- `11:21:29`   data/a2a/threads/0805201645.json: 3400 h (141.7 d)
- `11:21:29`   data/a2a/registry.json: 3381 h (140.9 d)
- `11:21:29`   data/a2a/tasks.json: 3381 h (140.9 d)
- `11:21:29`   data/a2a/stalled.json: 3379 h (140.8 d)
- `11:21:29`   data/_state/fred-categories.json: 3323 h (138.5 d)
- `11:21:29`   data/warm/oecd/flow-triplets.json.gz: 3296 h (137.3 d)
- `11:21:29`   data/warm/portwatch/layer-choice.json: 3277 h (136.5 d)
- `11:21:29`   data/warm/archived-fred/_index.json: 3200 h (133.3 d)
- `11:21:29`   data/tv-bars-status.json: 3191 h (133.0 d)
- `11:21:29`   data/warm/tv-bars/_index.json: 3191 h (133.0 d)
- `11:21:29`   data/warm/tv-bars/_state.json: 3191 h (133.0 d)
- `11:21:29`   data/warm/nyfed-research/_manifest.json: 3162 h (131.7 d)
- `11:21:29`   data/providers/tape/cvd-daily.json: 3129 h (130.4 d)
- `11:21:29`   data/providers/finra/shortvol.json: 3129 h (130.4 d)
- `11:21:29`   data/tape-truth.json: 3129 h (130.4 d)
- `11:21:29`   data/industry-case.json: 3127 h (130.3 d)
- `11:21:29`   data/floor-audit/config.json: 3081 h (128.4 d)
- `11:21:29`   data/warm/worldbank-full/catalog.json.gz: 2986 h (124.4 d)
- `11:21:29`   data/tv-watchlists.json: 2968 h (123.7 d)
- `11:21:29`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2959 h (123.3 d)
- `11:21:29`   data/tv-sources.json: 2951 h (123.0 d)
- `11:21:29`   data/macro-frontrun-sniffer.json: 2602 h (108.4 d)
- `11:21:29`   data/frontrun-sniffer.json: 2602 h (108.4 d)
- `11:21:29`   data/portfolio-manager-brief.json: 2596 h (108.2 d)
- `11:21:29`   data/wealth-plan-snapshot.json: 2590 h (107.9 d)
- `11:21:29`   data/alert-history.json: 2587 h (107.8 d)
- `11:21:29`   data/fomc-calibration.json: 2462 h (102.6 d)
- `11:21:29`   data/history/lev-etf-tilt.json: 2395 h (99.8 d)
- `11:21:29`   data/config/nyfed-pd-spec.json: 2393 h (99.7 d)
- `11:21:29`   data/providers/h41/WLRRAFOIAL.json: 2378 h (99.1 d)
- `11:21:29`   data/composite-snapshots.json: 2376 h (99.0 d)
- `11:21:29`   data/ath.json: 2371 h (98.8 d)
- `11:21:29`   data/auction-tenor-signals.json: 2367 h (98.6 d)
- `11:21:29`   data/credit-stress-history.json: 2365 h (98.5 d)
- `11:21:29` outputs that crossed the 7-day line since the Dec 25 run (7-8 d old): 1
- `11:21:29`   data/sec-cik-ticker-map.json: 8.0 d
- `11:21:29` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:21:29` data/_fleet-monitor.json 8.9 h old: version 1.3.1 | at 2026-12-26T02:29:58.659011+00:00 | 2 finding(s)
- `11:21:29`   {"lambda": "justhodl-symdir", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 192, "errors": 0, "throttles": 4, "error_rate_pct": 0.0}
- `11:21:29`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 5378, "inflight": 0, "total": 5378}}
- `11:21:29` data/warm/fmp/manifest.json 11.1 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:21:29` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:21:29` alarms_in_alarm: none
- `11:21:29` anomaly_held: 0
- `11:21:29` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:21:29` backstop_age_h: 1.3
- `11:21:29` baseline_usd_day: 13.84
- `11:21:29` breach_221_function: unknown-function
- `11:21:29` breach_221_recorded_at: 2026-12-26T01:44:01.728401+00:00
- `11:21:29` budget_actual: 281.036
- `11:21:29` budget_forecast: 404.205
- `11:21:29` cap: 400.0
- `11:21:29` capped: 6
- `11:21:29` dead_retired: 24
- `11:21:29` engines_fresh: 812
- `11:21:29` engines_missed_two_slots: 49
- `11:21:29` event_kinds: {"fuse": 1, "anomaly": 2, "anomaly-release": 2, "restore": 1, "service-spend": 1, "trigger-breach": 1}
- `11:21:29` events_since_18500: 8
- `11:21:29` held_total: 6
- `11:21:29` meter_top: symdir $43.71; polygon-bank $2.35; finra-full $1.83; eia-bank $1.60; outcome-checker $1.22; fmp-walker $0.96
- `11:21:29` mode: enforce
- `11:21:29` monitor_findings: 2
- `11:21:29` mtd: 281.04
- `11:21:29` newly_dead: 1
- `11:21:29` out_dead: 187
- `11:21:29` out_fresh: 1471
- `11:21:29` out_missing: 23
- `11:21:29` out_stale: 120
- `11:21:29` outputs: 1801
- `11:21:29` projected_eom: 364.43
- `11:21:29` relay_marker_age_h: 8.7
- `11:21:29` s3_usd_recent: 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23; 2026-12-24 16.64
- `11:21:29` s3_watch_top: (no writer rows)
- `11:21:29` stage: NORMAL
- `11:21:29` stage_since: 2026-12-25T20:11:26.538047+00:00
- `11:21:29` storage_day: 2026-12-25
- `11:21:29` storage_last_gb: 1546.316
- `11:21:29` storage_last_level: None
- `11:21:29` storage_live_partial_days: 2026-12-20,2026-12-21,2026-12-22,2026-12-23
- `11:21:29` symdir_inv_36h: 48578
- `11:21:29` tv-bars_inv_36h: 0
- `11:21:29` version: 1.9.0
- `11:21:29` versioning: None
- `11:21:29` ✅ daily health status read; nothing changed (stage NORMAL, MTD $281.036, forecast $404.205, CAP 6, ANOM 0, fresh outputs 1471 of 1801)

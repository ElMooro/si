# ops 19208 - daily health status 2026-12-29 (governor status + caps + s3_watch + events since ops 19104, the two gate-refused pushes' functions, output freshness, fleet-error-monitor, FMP hold; Tuesday, day 29 of December; read-only)

**Status:** success  
**Duration:** 15.6s  
**Finished:** 2026-12-29T11:20:49+00:00  

## Data

| age_h_bankruptcies | age_h_edge-discovery | age_h_edge-discovery-graduated | age_h_provider-fund-flow-research | age_h_sec-cik-ticker-map | age_h_stoxx_V2TX | age_h_te-feed | alarms_in_alarm | anomaly_held | anomaly_holds_month | backstop_age_h | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_19104 | gate_blocked_landed_anyway | gate_blocked_main_ahead | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | s3_watch_top | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | symdir_inv_36h | symdir_peak_hour | tv-bars_inv_36h | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 198.8 | 48.3 | 216.3 | 445.3 | 71.2 | 200.9 | 200.8 | none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 1.2 | 13.84 | 316.427 | 342.538 | 400.0 | 6 | 24 | 818 | 31 | {} | 0 | none | opportunity-calibrator,port-cargo | 6 | symdir $46.36; polygon-bank $2.62; finra-full $1.84; eia-bank $1.78; outcome-checker $1.24; fmp-walker $1.07 | enforce | 2 | 316.43 | 5 | 194 | 1490 | 23 | 96 | 1803 | 358.32 | 59.4 | 2026-12-23 9.23; 2026-12-24 16.64; 2026-12-25 8.22; 2026-12-26 9.99; 2026-12-27 6.46 | (no writer rows) | NORMAL | 2026-12-25T20:11:26.538047+00:00 | 2026-12-28 | 1565.412 | None | 2026-12-23 | 30351 | 2836 | 0 | 1.9.0 | None |

## Log
## A. governor status

- `11:20:36` version 1.9.0 mode enforce stage NORMAL since 2026-12-25T20:11:26.538047+00:00
- `11:20:36` cap $400.0 (budget) | budget limit $400.0 actual $316.427 forecast $342.538
- `11:20:36` thresholds: {"baseline_usd_day": 13.84, "brake_at": 324.33, "cap": 400.0, "cap_at_risk_even_frozen": false, "days_left": 2.53, "freeze_at": 339.33, "freeze_line_floored": false, "frozen_eom": 338.1, "lag_buffer": 6.92, "mtd": 316.43, "projected_eom": 358.32, "reserve": 60.67, "residual_usd_day": 5.84, "sources": {"budget_actual": 316.427, "ce_mtd": 316.4268}, "steps": [324.33, 329.33, 334.33]}
- `11:20:36` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:20:36` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:20:36` anomaly held (ANOM): none
- `11:20:36` fuse: {"checked_at": "2026-12-29T11:07:37.802985+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 1.28, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-polygon-bank", 0.37], ["justhodl-eia-bank", 0.25], ["justhodl-signal-scorecard", 0.16], ["justhodl-cycle-features", 0.16], ["justhodl-symdir", 0.08], ["justhodl-value-bands", 0.07], ["justhodl-snb", 0.05], ["justhodl-debt-due", 0.04]]}
- `11:20:36` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 27 functions ran, fleet $1.28/day; month-to-date top: justhodl-symdir $46.36, justhodl-polygon-bank $2.62, justhodl-finra-full $1.84"], "mode": "enforce", "mtd": 317.3, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 13.84, "brake_at": 324.27, "budget_forecast": 342.538, "budget_limit": 400.0, "cap": 400.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 2.54, "freeze_at": 339.27, "freeze_line_floored": false, "frozen_eom": 339.02, "lag_buffer": 6.92, "mtd": 317.3, "projected_eom": 359.31, "reserve": 60.73, "residual_source": "median7", "residual_usd_day": 5.84, "sources": {"bud
- `11:20:36` cadence sentinel: {"checked": 966, "checked_at": "2026-12-29T00:07:37.685745+00:00", "day": "2026-12-29", "errors": [], "violators": []} | fixed entries: 0
- `11:20:36` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:20:36` meter: {"active": 27, "daily": {"2026-12-15": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [12.0, 0.00014], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [9.0, 2.8e-05], "benzinga-news-agent": [4.0, 5.2e-05], "bls-employment-api-v2": [1.0, 3.8e-05], "bls-labor-agent": [7.0, 0.00075], "bond-indices-agent": [8.0, 0.000672], "census-economic-agent": [7.0, 0.000339], "cftc-futures-positioning-agent": [9.0, 0.000207], "chatgpt-agent-api": [6.0, 0.0], "coinmarketcap-agent": [2.0, 1.3e-05], "daily-liquidity-report": [1.0, 9.7e-05], "dollar-strength-agent": [8.0, 0.000691], "eia-energy-agent": [1.0, 0.000326], "enhanced-repo-agent": [9.0, 8.5e-05], "fedliquidityapi": [1
- `11:20:36` storage: day 2026-12-28 | versioning None | warn_days [] | trip_days None
- `11:20:36` storage last assessment: {"day": "2026-12-27", "delta_gb": 9.24, "delta_objects": 61306, "delta_pct": 0.59, "gb": 1565.412, "level": null, "objects": 14649475, "prev": "2026-12-26", "prev_gb": 1556.173, "reason": "growth +9.2 GB (+0.6%), +61306 objects over 2026-12-27"}
- `11:20:36` S3 line, last 10 days: 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15, 2026-12-23 $9.23, 2026-12-24 $16.64, 2026-12-25 $8.22, 2026-12-26 $9.99, 2026-12-27 $6.46  (at the Dec 28 run: Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99)
- `11:20:36` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` ⚠ S3 line $9.23 on 2026-12-23 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` ⚠ S3 line $16.64 on 2026-12-24 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` ⚠ S3 line $8.22 on 2026-12-25 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` ⚠ S3 line $9.99 on 2026-12-26 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` ⚠ S3 line $6.46 on 2026-12-27 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call
- `11:20:36` service spend 2026-12-23: total $14.70 | Amazon Simple Storage Service $9.23, AWS Lambda $4.52, AmazonCloudWatch $0.46, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:36` service spend 2026-12-24: total $22.12 | Amazon Simple Storage Service $16.64, AWS Lambda $4.21, AmazonCloudWatch $0.71, Amazon DynamoDB $0.15, AWS Cost Explorer $0.14, AWS Secrets Manager $0.12
- `11:20:36` service spend 2026-12-25: total $22.40 | AWS Lambda $13.29, Amazon Simple Storage Service $8.22, AmazonCloudWatch $0.35, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:20:36` service spend 2026-12-26: total $12.58 | Amazon Simple Storage Service $9.99, AWS Lambda $1.77, AmazonCloudWatch $0.31, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09
- `11:20:36` service spend 2026-12-27: total $9.40 | Amazon Simple Storage Service $6.46, AWS Lambda $2.19, AmazonCloudWatch $0.25, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09
- `11:20:36` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:20:36` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:20:37` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:20:37` storage_selftest live days: {"2026-12-23": {"gb": 1539.496, "objects": 14380872}, "2026-12-24": {"gb": 1546.316, "objects": 14462056}, "2026-12-25": {"gb": 1551.555, "objects": 14532909}, "2026-12-26": {"gb": 1556.173, "objects": 14588169}, "2026-12-27": {"gb": 1565.412, "objects": 14649475}}
- `11:20:37` ⚠ storage_selftest: 1 of the last days read as partial (2026-12-23: partial point for 2026-12-23 (3 of 4 storage types missing) - waiting for the complete day)
- `11:20:42` s3_watch (last hour of the bucket access log, priced per writer; holds nothing): {"ok": true, "reason": null, "hours": 1.0, "log_files": 322, "read": 300, "who": [{"kind": "role", "name": "justhodl-polygon-bank", "writes": 176, "reads": 176, "usd": 0.002}, {"kind": "role", "name": "justhodl-stock-screener", "writes": 0, "reads": 1201, "usd": 0.0005}, {"kind": "role", "name": "justhodl-buyback-heat", "writes": 0, "reads": 886, "usd": 0.0004}, {"kind": "role", "name": "justhodl-signal-harvester", "writes": 32, "reads": 593, "usd": 0.0004}, {"kind": "role", "name": "justhodl-hot-money", "writes": 0, "reads": 752, "usd": 0.0003}, {"kind": "role", "name": "justhodl-signal-scorecard", "writes": 0, "reads": 570, "usd": 0.0002}, {"kind": "role", "name": "justhodl-value-bands", "writes": 0, "reads": 403, "usd": 0.0002}, {"kind": "role", "name": "justhodl-a2a-bus", "writes": 17, "reads": 150, "usd": 0.0001}, {"kind": "role", "name": "justhodl-regime-anomaly", "writes": 0, "reads": 233, "usd": 0.0001}, {"kind": "role", "name": "justhodl-symdir", "writes": 0, "reads": 224, "usd": 0.0001}, {"kind": "user", "name": "github-actions-justhodl", "writes": 0, "reads": 56, "usd": 0.0}, {"kind": "role", "name": "justhodl-ai-brief-router", "writes": 0, "reads": 16, "usd": 0.0}, {"kind": "role", "name": "justhodl-analytics-snapshot", "writes": 0, "reads": 71, "usd": 0.0}, {"kind": "role", "name": "justhodl-backend-agent", "writes": 0, "reads": 86, "usd": 0.0}, {"kind": "role", "n
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:20:42` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:20:42` released: {"justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:20:42` month-to-date top 25: symdir $46.36, polygon-bank $2.62, finra-full $1.84, eia-bank $1.78, outcome-checker $1.24, fmp-walker $1.07, data-census $0.91, signal-genealogy $0.91, tradingview $0.76, search-library $0.73, fmp-bank $0.71, national-stats $0.68, bank-histories $0.64, katlin $0.61, thesis-engine $0.61, institutions $0.59, wl-engines $0.56, flow-lookthrough $0.55, ecb-deep $0.55, bank-factors $0.53
- `11:20:42` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 46.36)]
## C. governor event records since ops 19104 (2026-12-28 11:13 UTC), the relay marker, backstop state, alarm states

- `11:20:42` event records since the Dec 28 run: 0 | kinds {} | newest -
- `11:20:42` relay marker 59.4 h old: 3 relayed keys | {"last_key": "***.726063Z-service-spend.json", "updated": "2026-12-26T23:59:26.164912Z", "issues_opened": 1}
- `11:20:42` spend-governor/backstop.json 1.2 h old: {"checked_at": "2026-12-29T10:06:50.957933+00:00", "closures": 0, "month": "2026-12"}
- `11:20:42` spend-governor/backstop-flow.json 0.7 h old: {"at": "2026-12-29T10:37:38.364985+00:00", "checked_at": "2026-12-29T10:37:38.364985+00:00", "closures": 0, "misses": 0, "month": "2026-12"}
- `11:20:43` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:20:43` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:20:43` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:20:43` alarm justhodl-logs-ingestion-2gb-hour: OK since 2026-10-21 00:19:48.371000+00:00
- `11:20:43` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:20:43` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:20:43` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:20:43` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:20:43` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:20:43` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## C2. the two functions whose pushes the cadence-floor gate refused this morning (ea873714 09:52, 67a21822 09:54 Dec 29): what runs on AWS + tv-bars / symdir invocations by hour

- `11:20:43` opportunity-calibrator: LastModified 2026-12-28T10:25:56.000+0000 (gate refused a push at 2026-12-29T09:52:00) | state Active | update Successful | mem 256 timeout 240 | Opportunity Engine Calibrator - measures each scoring factor
- `11:20:43` port-cargo: LastModified 2026-12-25T10:15:34.000+0000 (gate refused a push at 2026-12-29T09:54:00) | state Active | update Successful | mem 1536 timeout 780 | IMF PortWatch Daily_Ports_Data - per-port daily import/expor
- `11:20:43` ⚠ main is ahead of AWS for ['opportunity-calibrator', 'port-cargo'] - their pushes failed deploy-lambdas at preflight (test_cadence_floor: brain-reader.yml x4, code-ai-loop.yml x6, khalid-indicators.yml x3 fire more than once a day and are not exempt in config/cadence-floor.json); every engine push fails the same way until a build session exempts them with a reason or retimes them - Khalid's cadence rule, his call
- `11:20:44` justhodl-tv-bars last 36 h: 0 invocations in 0 hours with any; no invocation
- `11:20:45` justhodl-symdir last 36 h: 30351 invocations in 35 hours with any; 12-28 10h I63 E0 T0; 12-28 12h I772 E0 T54; 12-28 13h I32 E0 T0; 12-28 14h I628 E0 T7; 12-28 15h I2072 E0 T54; 12-28 16h I2647 E0 T41; 12-28 17h I2836 E0 T55; 12-28 18h I1321 E0 T26; 12-28 19h I1904 E0 T89; 12-28 20h I1411 E0 T41; 12-28 21h I322 E0 T8; 12-28 22h I638 E0 T10; 12-28 23h I326 E0 T0; 12-29 01h I1043 E0 T29; 12-29 02h I923 E0 T14; 12-29 03h I1487 E0 T18; 12-29 04h I1295 E0 T30; 12-29 05h I47 E0 T0; 12-29 06h I112 E0 T0; 12-29 07h I119 E0 T0; 12-29 08h I142 E0 T0; 12-29 09h I40 E0 T0; 12-29 10h I49 E0 T0; 12-29 11h I6 E0 T0
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:20:45` manifest 2026-12-28T20:26:00.949475+00:00 (engine-manifest.v3): 919 engines with data/ keys of 1064 listed, 1803 declared data/ keys
- `11:20:49` outputs by tier: {'FRESH': 1490, 'DEAD': 194, 'STALE': 96, 'MISSING': 23} (Mon Dec 28, ops 19104: fresh 1339, stale 251, dead 190, missing 23 of 1,803 with 919 engines; Sun Dec 27: 1331 / 260 / 187 / 23 of 1,801)
- `11:20:49` SILENT engines - ALL outputs 54 h - 7 d old (Mon Dec 28: 107 - the Monday-after-a-weekend reading, ~75 weekday-only market engines; Sun Dec 27: 41; Tue Dec 22 was ~45): 31
- `11:20:49`   smart-wake: 1 output(s) 144-144 h
- `11:20:49`   chart-vision: 1 output(s) 139-139 h
- `11:20:49`   bloomberg-v8: 1 output(s) 138-138 h
- `11:20:49`   powell-pivot: 1 output(s) 135-135 h
- `11:20:49`   stealth-flow: 1 output(s) 134-134 h
- `11:20:49`   theme-cascade-backtest: 1 output(s) 132-132 h
- `11:20:49`   inventory-drawdown: 1 output(s) 132-132 h
- `11:20:49`   forced-selling-bounce: 1 output(s) 131-131 h
- `11:20:49`   accum-composite: 1 output(s) 130-130 h
- `11:20:49`   distribution-composite: 1 output(s) 130-130 h
- `11:20:49`   fi-census: 2 output(s) 130-130 h
- `11:20:49`   nyfed-dealer-survey: 1 output(s) 128-128 h
- `11:20:49`   nasdaq-datalink-agent: 1 output(s) 124-124 h
- `11:20:49`   etf-census: 2 output(s) 124-124 h
- `11:20:49`   institutions: 6 output(s) 108-129 h
- `11:20:49`   regime-conditional-trust: 1 output(s) 95-95 h
- `11:20:49`   naaim: 1 output(s) 90-90 h
- `11:20:49`   fmp-fundamentals-agent: 1 output(s) 89-89 h
- `11:20:49`   liquidity-profile: 1 output(s) 85-85 h
- `11:20:49`   portwatch: 2 output(s) 72-72 h
- `11:20:49`   trade-map: 1 output(s) 70-70 h
- `11:20:49`   treasury-noise: 2 output(s) 70-70 h
- `11:20:49`   brain-compiler: 1 output(s) 70-70 h
- `11:20:49`   base-rates: 1 output(s) 69-69 h
- `11:20:49`   spx-beaters: 1 output(s) 69-69 h
- `11:20:49`   beaters-grader: 1 output(s) 68-68 h
- `11:20:49`   ici-flows: 1 output(s) 64-64 h
- `11:20:49`   wl-engines: 3 output(s) 60-61 h
- `11:20:49`   thesis-engine: 2 output(s) 60-60 h
- `11:20:49`   forward-returns: 1 output(s) 56-56 h
- `11:20:49`   symbol-dictionary: 1 output(s) 54-54 h
- `11:20:49` engines with at least one output < 30 h: 818 of 919 (Mon Dec 28: 739 of 919; Sun Dec 27: 735 of 919)
- `11:20:49` DEAD outputs (>= 7 d), oldest first, 194 total (Dec 28: 190, 24 of them retired engines' only; known: the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json, equity-ftd, bond-crisis-analogs, bis/xru, sec-cik-ticker-map, edge-discovery-graduated (8 d), te-feed.json (key 401), stoxx_V2TX + early-warning bankruptcies main file (all three crossed Dec 28)):
- `11:20:49` of these, 24 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:20:49`   data/feedback-summary.json: 5735 h (238.9 d)
- `11:20:49`   data/user-watchlist.json: 5660 h (235.8 d)
- `11:20:49`   data/user-trades-stats.json: 5660 h (235.8 d)
- `11:20:49`   data/user-trades.json: 5660 h (235.8 d)
- `11:20:49`   data/carry-surface/alert-history.json: 4987 h (207.8 d)
- `11:20:49`   data/_alerts/convergence-radar-alerted.json: 4814 h (200.6 d)
- `11:20:49`   data/quiver-congress-cache.json: 4485 h (186.9 d)
- `11:20:49`   data/_cache/chokepoint-irreplaceability.json: 4316 h (179.8 d)
- `11:20:49`   data/khalid-config.json: 4031 h (168.0 d)
- `11:20:49`   data/_state/fleet-integrity-baseline.json: 3597 h (149.9 d)
- `11:20:49`   data/ecb-confidence.json: 3568 h (148.7 d)
- `11:20:49`   data/audit/inventory.json: 3518 h (146.6 d)
- `11:20:49`   data/calibration-snapshot.json: 3518 h (146.6 d)
- `11:20:49`   data/asymmetric-scorer.json: 3518 h (146.6 d)
- `11:20:49`   data/a2a/decisions.json: 3517 h (146.5 d)
- `11:20:49`   data/a2a/patches.json: 3512 h (146.3 d)
- `11:20:49`   data/a2a/cli-sessions.json: 3496 h (145.7 d)
- `11:20:49`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3490 h (145.4 d)
- `11:20:49`   data/macro-frontrun-sniffer-history.json: 3490 h (145.4 d)
- `11:20:49`   data/_state/d1-classification-cache.json: 3486 h (145.3 d)
- `11:20:49`   data/_state/d1-scan-cursor.json: 3486 h (145.3 d)
- `11:20:49`   data/audit/approvals.json: 3484 h (145.2 d)
- `11:20:49`   data/_alerts/frontrun-sniffer-alert-state.json: 3478 h (144.9 d)
- `11:20:49`   data/frontrun-sniffer-history.json: 3478 h (144.9 d)
- `11:20:49`   data/auction-crisis-alert-state.json: 3477 h (144.9 d)
- `11:20:49`   data/divergence-interpreted-state.json: 3475 h (144.8 d)
- `11:20:49`   data/a2a/threads/0805201645.json: 3472 h (144.7 d)
- `11:20:49`   data/a2a/registry.json: 3453 h (143.9 d)
- `11:20:49`   data/a2a/tasks.json: 3453 h (143.9 d)
- `11:20:49`   data/a2a/stalled.json: 3451 h (143.8 d)
- `11:20:49`   data/_state/fred-categories.json: 3395 h (141.5 d)
- `11:20:49`   data/warm/oecd/flow-triplets.json.gz: 3368 h (140.3 d)
- `11:20:49`   data/warm/portwatch/layer-choice.json: 3349 h (139.5 d)
- `11:20:49`   data/warm/archived-fred/_index.json: 3272 h (136.3 d)
- `11:20:49`   data/tv-bars-status.json: 3263 h (136.0 d)
- `11:20:49`   data/warm/tv-bars/_index.json: 3263 h (136.0 d)
- `11:20:49`   data/warm/tv-bars/_state.json: 3263 h (136.0 d)
- `11:20:49`   data/warm/nyfed-research/_manifest.json: 3234 h (134.7 d)
- `11:20:49`   data/providers/tape/cvd-daily.json: 3201 h (133.4 d)
- `11:20:49`   data/providers/finra/shortvol.json: 3201 h (133.4 d)
- `11:20:49`   data/tape-truth.json: 3201 h (133.4 d)
- `11:20:49`   data/industry-case.json: 3199 h (133.3 d)
- `11:20:49`   data/floor-audit/config.json: 3153 h (131.4 d)
- `11:20:49`   data/warm/worldbank-full/catalog.json.gz: 3058 h (127.4 d)
- `11:20:49`   data/warm/gdelt-full/_state/v1-queue.json.gz: 3031 h (126.3 d)
- `11:20:49`   data/tv-sources.json: 3023 h (126.0 d)
- `11:20:49`   data/macro-frontrun-sniffer.json: 2674 h (111.4 d)
- `11:20:49`   data/frontrun-sniffer.json: 2674 h (111.4 d)
- `11:20:49`   data/portfolio-manager-brief.json: 2668 h (111.2 d)
- `11:20:49`   data/wealth-plan-snapshot.json: 2662 h (110.9 d)
- `11:20:49`   data/alert-history.json: 2659 h (110.8 d)
- `11:20:49`   data/fomc-calibration.json: 2534 h (105.6 d)
- `11:20:49`   data/history/lev-etf-tilt.json: 2467 h (102.8 d)
- `11:20:49`   data/config/nyfed-pd-spec.json: 2465 h (102.7 d)
- `11:20:49`   data/providers/h41/WLRRAFOIAL.json: 2450 h (102.1 d)
- `11:20:49`   data/composite-snapshots.json: 2448 h (102.0 d)
- `11:20:49`   data/ath.json: 2443 h (101.8 d)
- `11:20:49`   data/auction-tenor-signals.json: 2439 h (101.6 d)
- `11:20:49`   data/credit-stress-history.json: 2437 h (101.5 d)
- `11:20:49`   data/insider-aggregate-history.json: 2437 h (101.5 d)
- `11:20:49` outputs that crossed the 7-day line since the Dec 28 run (7-8 d old): 5
- `11:20:49`   data/backups/proven-portfolio-history-before-1.3.0.json: 7.3 d
- `11:20:49`   data/_state/ishares-product-map.json: 7.3 d
- `11:20:49`   data/early-warning/oil-flows.json: 7.3 d
- `11:20:49`   data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json: 7.2 d
- `11:20:49`   data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json: 7.2 d
- `11:20:49` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
- `11:20:49` watched: data/edge-discovery-graduated.json -> 216.3 h / 9.01 d (297 bytes)
- `11:20:49` watched: data/edge-discovery.json -> 48.3 h / 2.01 d (139 bytes)
- `11:20:49` watched: data/te-feed.json -> 200.8 h / 8.37 d (878866 bytes)
- `11:20:49` watched: data/warm/blackswan/stoxx_V2TX.json -> 200.9 h / 8.37 d (16867 bytes)
- `11:20:49` watched: data/early-warning/bankruptcies.json -> 198.8 h / 8.28 d (3940 bytes)
- `11:20:49` watched: data/sec-cik-ticker-map.json -> 71.2 h / 2.97 d (149147 bytes)
- `11:20:49` watched: data/provider-fund-flow-research.json -> 445.3 h / 18.55 d (3769884 bytes)
- `11:20:49` ⚠ data/edge-discovery-graduated.json is 9.0 d old - the Sunday 11:03 UTC edge-discovery run did not rewrite the graduated set (8.0 d yesterday, weekly engine, next attempt Sunday Jan 3; data/edge-discovery.json age above says whether the run itself wrote)
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:20:49` data/_fleet-monitor.json 8.8 h old: version 1.3.1 | at 2026-12-29T02:30:01.451873+00:00 | 2 finding(s) (Dec 28: symdir THROTTLED 50 throttles + DLQ_BACKLOG 5,733)
- `11:20:49`   {"lambda": "justhodl-symdir", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 1348, "errors": 0, "throttles": 37, "error_rate_pct": 0.0}
- `11:20:49`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 5762, "inflight": 0, "total": 5762}}
- `11:20:49` data/warm/fmp/manifest.json 11.7 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:20:49` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:20:49` age_h_bankruptcies: 198.8
- `11:20:49` age_h_edge-discovery: 48.3
- `11:20:49` age_h_edge-discovery-graduated: 216.3
- `11:20:49` age_h_provider-fund-flow-research: 445.3
- `11:20:49` age_h_sec-cik-ticker-map: 71.2
- `11:20:49` age_h_stoxx_V2TX: 200.9
- `11:20:49` age_h_te-feed: 200.8
- `11:20:49` alarms_in_alarm: none
- `11:20:49` anomaly_held: 0
- `11:20:49` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:20:49` backstop_age_h: 1.2
- `11:20:49` baseline_usd_day: 13.84
- `11:20:49` budget_actual: 316.427
- `11:20:49` budget_forecast: 342.538
- `11:20:49` cap: 400.0
- `11:20:49` capped: 6
- `11:20:49` dead_retired: 24
- `11:20:49` engines_fresh: 818
- `11:20:49` engines_missed_two_slots: 31
- `11:20:49` event_kinds: {}
- `11:20:49` events_since_19104: 0
- `11:20:49` gate_blocked_landed_anyway: none
- `11:20:49` gate_blocked_main_ahead: opportunity-calibrator,port-cargo
- `11:20:49` held_total: 6
- `11:20:49` meter_top: symdir $46.36; polygon-bank $2.62; finra-full $1.84; eia-bank $1.78; outcome-checker $1.24; fmp-walker $1.07
- `11:20:49` mode: enforce
- `11:20:49` monitor_findings: 2
- `11:20:49` mtd: 316.43
- `11:20:49` newly_dead: 5
- `11:20:49` out_dead: 194
- `11:20:49` out_fresh: 1490
- `11:20:49` out_missing: 23
- `11:20:49` out_stale: 96
- `11:20:49` outputs: 1803
- `11:20:49` projected_eom: 358.32
- `11:20:49` relay_marker_age_h: 59.4
- `11:20:49` s3_usd_recent: 2026-12-23 9.23; 2026-12-24 16.64; 2026-12-25 8.22; 2026-12-26 9.99; 2026-12-27 6.46
- `11:20:49` s3_watch_top: (no writer rows)
- `11:20:49` stage: NORMAL
- `11:20:49` stage_since: 2026-12-25T20:11:26.538047+00:00
- `11:20:49` storage_day: 2026-12-28
- `11:20:49` storage_last_gb: 1565.412
- `11:20:49` storage_last_level: None
- `11:20:49` storage_live_partial_days: 2026-12-23
- `11:20:49` symdir_inv_36h: 30351
- `11:20:49` symdir_peak_hour: 2836
- `11:20:49` tv-bars_inv_36h: 0
- `11:20:49` version: 1.9.0
- `11:20:49` versioning: None
- `11:20:49` ✅ daily health status read; nothing changed (stage NORMAL, MTD $316.427, forecast $342.538, CAP 6, ANOM 0, fresh outputs 1490 of 1803)

# ops 19211 - daily health status 2026-12-30 (governor status + caps + s3_watch + events since ops 19208, the $600 cap, yesterday's gate-refused functions, output freshness, fleet-error-monitor, FMP hold; Wednesday, day 30 of December; read-only)

**Status:** success  
**Duration:** 15.4s  
**Finished:** 2026-12-30T11:21:52+00:00  

## Data

| age_h_bankruptcies | age_h_edge-discovery | age_h_edge-discovery-graduated | age_h_ishares-product-map | age_h_oil-flows | age_h_provider-fund-flow-research | age_h_sec-cik-ticker-map | age_h_stoxx_V2TX | age_h_te-feed | alarms_in_alarm | anomaly_held | anomaly_holds_month | backstop_age_h | baseline_usd_day | brake_line | budget_actual | budget_forecast | budget_limit | budgets | cap | cap_source | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_19208 | gate_refused_landed | gate_refused_main_ahead | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | s3_watch_top | selftest_records | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | symdir_inv_36h | symdir_peak_hour | tv-bars_inv_36h | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 222.8 | 72.3 | 240.3 | 7.4 | 198.8 | 469.3 | 95.2 | 224.9 | 224.9 | none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | -0.0 | 13.17 | None | 324.301 | 342.525 | 600.0 | JustHodl-Daily-Spend-Guard,JustHodl-Monthly-Hard-Cap-600 | 600.0 | budget | 6 | 25 | 822 | 36 | {"anomaly": 2, "anomaly-release": 2} | 4 | opportunity-calibrator,port-cargo | none | 6 | symdir $46.98; polygon-bank $2.73; finra-full $1.94; eia-bank $1.85; outcome-checker $1.25; fmp-walker $1.11 | enforce | 2 | 324.3 | 3 | 195 | 1505 | 23 | 93 | 1816 | 351.0 | 1.5 | 2026-12-24 16.64; 2026-12-25 8.22; 2026-12-26 9.99; 2026-12-27 6.46; 2026-12-28 6.99 | (no writer rows) | 4 | NORMAL | 2026-12-25T20:11:26.538047+00:00 | 2026-12-29 | 1573.389 | None | none | 20493 | 1930 | 0 | 1.9.1 | None |

## Log
## A. governor status

- `11:21:38` version 1.9.1 mode enforce stage NORMAL since 2026-12-25T20:11:26.538047+00:00
- `11:21:38` cap $600.0 (budget) | budget limit $600.0 actual $324.301 forecast $342.525
- `11:21:38` thresholds: {"baseline_usd_day": 13.17, "brake_at": 531.47, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 1.53, "freeze_at": 546.47, "freeze_line_floored": false, "frozen_eom": 338.83, "lag_buffer": 6.59, "mtd": 324.3, "projected_eom": 351.0, "reserve": 53.53, "residual_usd_day": 5.2, "sources": {"budget_actual": 324.301, "ce_mtd": 321.4362}, "steps": [531.47, 536.47, 541.47]}
- `11:21:38` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:21:38` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:21:38` anomaly held (ANOM): none
- `11:21:38` fuse: {"checked_at": "2026-12-30T10:07:37.796471+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 1.6, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 0.84], ["justhodl-energy-map", 0.22], ["justhodl-polygon-bank", 0.18], ["justhodl-stock-screener", 0.1], ["justhodl-signal-harvester", 0.04], ["justhodl-muni-book", 0.04], ["justhodl-crop-book", 0.02], ["justhodl-emissions-book", 0.01]]}
- `11:21:38` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 45 functions ran, fleet $3.00/day; month-to-date top: justhodl-symdir $46.98, justhodl-polygon-bank $2.73, justhodl-finra-full $1.94"], "mode": "enforce", "mtd": 325.58, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 13.17, "brake_at": 531.42, "budget_forecast": 342.525, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 1.54, "freeze_at": 546.42, "freeze_line_floored": false, "frozen_eom": 340.16, "lag_buffer": 6.59, "mtd": 325.58, "projected_eom": 352.4, "reserve": 53.58, "residual_source": "median7", "residual_usd_day": 5.2, "sources": {"bud
- `11:21:38` cadence sentinel: {"checked": 967, "checked_at": "2026-12-30T00:07:37.793002+00:00", "day": "2026-12-30", "errors": [], "violators": []} | fixed entries: 0
- `11:21:38` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:21:38` meter: {"active": 45, "daily": {"2026-12-16": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [8.0, 8.2e-05], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [12.0, 3.1e-05], "benzinga-news-agent": [5.0, 6.1e-05], "bls-employment-api-v2": [1.0, 3.7e-05], "bls-labor-agent": [5.0, 0.000241], "bond-indices-agent": [9.0, 0.000699], "census-economic-agent": [5.0, 0.000272], "cftc-futures-positioning-agent": [12.0, 0.000186], "chatgpt-agent-api": [4.0, 0.0], "coinmarketcap-agent": [2.0, 1.3e-05], "daily-liquidity-report": [1.0, 0.000104], "dollar-strength-agent": [10.0, 0.001255], "eia-energy-agent": [1.0, 0.000307], "enhanced-repo-agent": [7.0, 8.9e-05], "fedliquidityapi"
- `11:21:38` storage: day 2026-12-29 | versioning None | warn_days [] | trip_days None
- `11:21:38` storage last assessment: {"day": "2026-12-28", "delta_gb": 7.98, "delta_objects": 66483, "delta_pct": 0.51, "gb": 1573.389, "level": null, "objects": 14715958, "prev": "2026-12-27", "prev_gb": 1565.412, "reason": "growth +8.0 GB (+0.5%), +66483 objects over 2026-12-28"}
- `11:21:38` S3 line, last 10 days: 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15, 2026-12-23 $9.23, 2026-12-24 $16.64, 2026-12-25 $8.22, 2026-12-26 $9.99, 2026-12-27 $6.46, 2026-12-28 $6.99  (at the Dec 29 run: Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46)
- `11:21:38` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $9.23 on 2026-12-23 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $16.64 on 2026-12-24 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $8.22 on 2026-12-25 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $9.99 on 2026-12-26 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $6.46 on 2026-12-27 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` ⚠ S3 line $6.99 on 2026-12-28 - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call
- `11:21:38` service spend 2026-12-24: total $22.12 | Amazon Simple Storage Service $16.64, AWS Lambda $4.21, AmazonCloudWatch $0.71, Amazon DynamoDB $0.15, AWS Cost Explorer $0.14, AWS Secrets Manager $0.12
- `11:21:38` service spend 2026-12-25: total $22.40 | AWS Lambda $13.29, Amazon Simple Storage Service $8.22, AmazonCloudWatch $0.35, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:21:38` service spend 2026-12-26: total $12.58 | Amazon Simple Storage Service $9.99, AWS Lambda $1.77, AmazonCloudWatch $0.31, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09
- `11:21:38` service spend 2026-12-27: total $9.40 | Amazon Simple Storage Service $6.46, AWS Lambda $2.19, AmazonCloudWatch $0.25, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09
- `11:21:38` service spend 2026-12-28: total $10.51 | Amazon Simple Storage Service $6.99, AWS Lambda $2.76, AmazonCloudWatch $0.26, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09
- `11:21:38` ⚠ governor version 1.9.1 - 1.9.0 (shipped 2026-12-25 16:53, docs/ops/SPEND_GOVERNOR.md) expected; another version means a deploy this run did not know about
- `11:21:38` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:21:38` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:21:39` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:21:39` storage_selftest live days: {"2026-12-24": {"gb": 1546.316, "objects": 14462056}, "2026-12-25": {"gb": 1551.555, "objects": 14532909}, "2026-12-26": {"gb": 1556.173, "objects": 14588169}, "2026-12-27": {"gb": 1565.412, "objects": 14649475}, "2026-12-28": {"gb": 1573.389, "objects": 14715958}}
- `11:21:44` s3_watch (last hour of the bucket access log, priced per writer; holds nothing): {"ok": true, "reason": null, "hours": 1.0, "log_files": 1265, "read": 300, "who": [{"kind": "user", "name": "github-actions-justhodl", "writes": 3760, "reads": 565, "usd": 0.0408}, {"kind": "role", "name": "justhodl-dividend-book", "writes": 2064, "reads": 464, "usd": 0.0225}, {"kind": "role", "name": "justhodl-smart-money-footprints", "writes": 1264, "reads": 0, "usd": 0.0137}, {"kind": "role", "name": "justhodl-company-book", "writes": 992, "reads": 837, "usd": 0.011}, {"kind": "role", "name": "justhodl-fundamental-graphs", "writes": 1312, "reads": 265, "usd": 0.0105}, {"kind": "role", "name": "justhodl-symdir", "writes": 175, "reads": 8792, "usd": 0.0054}, {"kind": "role", "name": "justhodl-signal-harvester", "writes": 256, "reads": 560, "usd": 0.003}, {"kind": "role", "name": "justhodl-crop-book", "writes": 256, "reads": 0, "usd": 0.0028}, {"kind": "role", "name": "justhodl-stock-screener", "writes": 137, "reads": 2701, "usd": 0.0024}, {"kind": "role", "name": "justhodl-energy-map", "writes": 133, "reads": 489, "usd": 0.0016}, {"kind": "role", "name": "justhodl-new-issues", "writes": 89, "reads": 579, "usd": 0.0009}, {"kind": "role", "name": "justhodl-muni-book", "writes": 0, "reads": 1317, "usd": 0.0005}, {"kind": "role", "name": "justhodl-buyback-heat", "writes": 0, "reads": 1080, "usd": 0.0004}, {"kind": "role", "name": "justhodl-hot-money", "writes": 0, "reads": 917, "u
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:21:45` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:21:45` released: {"justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:21:45` month-to-date top 25: symdir $46.98, polygon-bank $2.73, finra-full $1.94, eia-bank $1.85, outcome-checker $1.25, fmp-walker $1.11, signal-genealogy $0.92, data-census $0.92, tradingview $0.78, search-library $0.74, fmp-bank $0.73, national-stats $0.71, bank-histories $0.66, thesis-engine $0.64, katlin $0.63, institutions $0.62, wl-engines $0.58, flow-lookthrough $0.57, ecb-deep $0.55, bank-factors $0.54
- `11:21:45` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 46.977)] (symdir read $46.36 yesterday, $45.37 the day before)
## C. governor event records since ops 19208 (2026-12-29 11:13 UTC), the relay marker, backstop state, alarm states

- `11:21:45` event records since the Dec 29 run: 4 | kinds {'anomaly': 2, 'anomaly-release': 2} | newest spend-governor/events/20261230T033622.115300Z-anomaly-release.json | of them ops 18612's selftest records: 4 (4 expected)
- `11:21:45`   20261230T033619.938803Z-anomaly.json  [ops 18612 selftest -> #227-#230]
- `11:21:45`   20261230T033620.745024Z-anomaly-release.json  [ops 18612 selftest -> #227-#230]
- `11:21:45`   20261230T033621.626046Z-anomaly.json  [ops 18612 selftest -> #227-#230]
- `11:21:45`   20261230T033622.115300Z-anomaly-release.json  [ops 18612 selftest -> #227-#230]
- `11:21:45` no real (non-selftest, non-service) governor event in the window: #227-#230 are the four selftest records and can be closed
- `11:21:45` relay marker 1.5 h old: 3 relayed keys | {"last_key": "***.115300Z-anomaly-release.json", "updated": "2026-12-30T09:50:15.971658Z", "issues_opened": 4}
- `11:21:45` spend-governor/backstop.json -0.0 h old: {"checked_at": "2026-12-30T11:21:36.809982+00:00", "closures": 0, "month": "2026-12"}
- `11:21:45` spend-governor/backstop-flow.json 0.7 h old: {"at": "2026-12-30T10:37:38.443884+00:00", "checked_at": "2026-12-30T10:37:38.443884+00:00", "closures": 0, "misses": 0, "month": "2026-12"}
- `11:21:45` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:21:45` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:21:45` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:21:45` alarm justhodl-logs-ingestion-2gb-hour: OK since 2026-10-21 00:19:48.371000+00:00
- `11:21:45` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:21:45` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:21:45` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:21:45` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:21:45` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:21:45` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
- `11:21:45` budget JustHodl-Daily-Spend-Guard: limit $20.0 | actual $8.923 | forecast $None
- `11:21:45` budget JustHodl-Monthly-Hard-Cap-600: limit $600.0 | actual $324.301 | forecast $342.525
## C2. the two functions whose pushes the gate refused yesterday (gate green since; do they run the pushed code now?) + tv-bars / symdir invocations by hour

- `11:21:45` opportunity-calibrator: LastModified 2026-12-29T17:25:15.000+0000 (gate refused a push at 2026-12-29T09:52:00) | state Active | update Successful | mem 256 timeout 240 | Opportunity Engine Calibrator - measures each scoring factor
- `11:21:46` port-cargo: LastModified 2026-12-29T17:19:25.000+0000 (gate refused a push at 2026-12-29T09:54:00) | state Active | update Successful | mem 1536 timeout 780 | IMF PortWatch Daily_Ports_Data - per-port daily import/expor
- `11:21:46` updated since the refused push (a later push or targeted dispatch landed them): ['opportunity-calibrator', 'port-cargo']
- `11:21:46` justhodl-tv-bars last 36 h: 0 invocations in 0 hours with any; no invocation
- `11:21:47` justhodl-symdir last 36 h: 20493 invocations in 33 hours with any; 12-29 09h I40 E0 T0; 12-29 10h I49 E0 T0; 12-29 11h I38 E0 T0; 12-29 12h I826 E0 T37; 12-29 13h I182 E0 T0; 12-29 14h I99 E0 T0; 12-29 15h I408 E0 T7; 12-29 16h I74 E0 T0; 12-29 17h I406 E0 T0; 12-29 18h I116 E0 T1; 12-29 19h I87 E0 T0; 12-29 20h I1143 E0 T17; 12-29 21h I14 E0 T0; 12-29 22h I7 E0 T0; 12-29 23h I353 E0 T0; 12-30 03h I990 E0 T21; 12-30 04h I1187 E0 T15; 12-30 05h I1606 E0 T20; 12-30 06h I1338 E0 T5; 12-30 07h I1930 E0 T12; 12-30 08h I820 E0 T5; 12-30 09h I1099 E0 T4; 12-30 10h I1758 E0 T6; 12-30 11h I429 E0 T4
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:21:47` manifest 2026-12-30T10:58:13.953737+00:00 (engine-manifest.v3): 928 engines with data/ keys of 1073 listed, 1816 declared data/ keys
- `11:21:51` outputs by tier: {'FRESH': 1505, 'STALE': 93, 'DEAD': 195, 'MISSING': 23} (Tue Dec 29, ops 19208: fresh 1490, stale 96, dead 194, missing 23 of 1,803 with 919 engines; Mon Dec 28: 1339 / 251 / 190 / 23)
- `11:21:51` SILENT engines - ALL outputs 54 h - 7 d old (Tue Dec 29: 31; Mon Dec 28: 107, the weekend reading): 36
- `11:21:51`   chart-vision: 1 output(s) 163-163 h
- `11:21:51`   bloomberg-v8: 1 output(s) 162-162 h
- `11:21:51`   powell-pivot: 1 output(s) 159-159 h
- `11:21:51`   stealth-flow: 1 output(s) 158-158 h
- `11:21:51`   theme-cascade-backtest: 1 output(s) 156-156 h
- `11:21:51`   forced-selling-bounce: 1 output(s) 155-155 h
- `11:21:51`   accum-composite: 1 output(s) 154-154 h
- `11:21:51`   distribution-composite: 1 output(s) 154-154 h
- `11:21:51`   fi-census: 2 output(s) 154-154 h
- `11:21:51`   nasdaq-datalink-agent: 1 output(s) 148-148 h
- `11:21:51`   etf-census: 2 output(s) 148-148 h
- `11:21:51`   naaim: 1 output(s) 114-114 h
- `11:21:51`   fmp-fundamentals-agent: 1 output(s) 113-113 h
- `11:21:51`   liquidity-profile: 1 output(s) 109-109 h
- `11:21:51`   portwatch: 2 output(s) 96-96 h
- `11:21:51`   trade-map: 1 output(s) 94-94 h
- `11:21:51`   base-rates: 1 output(s) 93-93 h
- `11:21:51`   spx-beaters: 1 output(s) 93-93 h
- `11:21:51`   beaters-grader: 1 output(s) 92-92 h
- `11:21:51`   ici-flows: 1 output(s) 88-88 h
- `11:21:51`   forward-returns: 1 output(s) 80-80 h
- `11:21:51`   symbol-dictionary: 1 output(s) 78-78 h
- `11:21:51`   xbrl-fundamentals: 2 output(s) 77-77 h
- `11:21:51`   spx-history: 1 output(s) 75-75 h
- `11:21:51`   alpha-calibrator: 2 output(s) 74-74 h
- `11:21:51`   gsi-calibrator: 1 output(s) 74-74 h
- `11:21:51`   jsi-calibrator: 1 output(s) 74-74 h
- `11:21:51`   gsi-horizons: 1 output(s) 74-74 h
- `11:21:51`   signal-orthogonality: 1 output(s) 74-74 h
- `11:21:51`   bagger-engine: 1 output(s) 71-71 h
- `11:21:51`   strategy-portfolio: 1 output(s) 71-71 h
- `11:21:51`   hiring-velocity: 1 output(s) 71-71 h
- `11:21:51`   provider-window-sentinel: 1 output(s) 69-69 h
- `11:21:51`   ma-target-predictor: 1 output(s) 69-69 h
- `11:21:51`   weekly-ai-review: 1 output(s) 69-69 h
- `11:21:51`   meta-improver: 1 output(s) 61-61 h
- `11:21:51` engines with at least one output < 30 h: 822 of 928 (Tue Dec 29: 818 of 919; Mon Dec 28: 739 of 919)
- `11:21:51` DEAD outputs (>= 7 d), oldest first, 195 total (Dec 29: 194, 24 of them retired engines' only; known: the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13), option-flow-research, polygon-options-flow, provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json, equity-ftd, bond-crisis-analogs, bis/xru, edge-discovery-graduated (9 d), te-feed.json (key 401), stoxx_V2TX, early-warning bankruptcies + oil-flows, ishares-product-map, the two discontinued FRED dollar series DTWEXM / DTWEXB):
- `11:21:51` of these, 25 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:21:51`   data/feedback-summary.json: 5759 h (239.9 d)
- `11:21:51`   data/user-watchlist.json: 5684 h (236.8 d)
- `11:21:51`   data/user-trades-stats.json: 5684 h (236.8 d)
- `11:21:51`   data/user-trades.json: 5684 h (236.8 d)
- `11:21:51`   data/carry-surface/alert-history.json: 5011 h (208.8 d)
- `11:21:51`   data/_alerts/convergence-radar-alerted.json: 4838 h (201.6 d)
- `11:21:51`   data/quiver-congress-cache.json: 4509 h (187.9 d)
- `11:21:51`   data/_cache/chokepoint-irreplaceability.json: 4340 h (180.8 d)
- `11:21:51`   data/khalid-config.json: 4055 h (169.0 d)
- `11:21:51`   data/_state/fleet-integrity-baseline.json: 3621 h (150.9 d)
- `11:21:51`   data/ecb-confidence.json: 3592 h (149.7 d)
- `11:21:51`   data/audit/inventory.json: 3542 h (147.6 d)
- `11:21:51`   data/calibration-snapshot.json: 3542 h (147.6 d)
- `11:21:51`   data/asymmetric-scorer.json: 3542 h (147.6 d)
- `11:21:51`   data/a2a/decisions.json: 3541 h (147.5 d)
- `11:21:51`   data/a2a/patches.json: 3536 h (147.3 d)
- `11:21:51`   data/a2a/cli-sessions.json: 3520 h (146.7 d)
- `11:21:51`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3514 h (146.4 d)
- `11:21:51`   data/macro-frontrun-sniffer-history.json: 3514 h (146.4 d)
- `11:21:51`   data/_state/d1-classification-cache.json: 3510 h (146.3 d)
- `11:21:51`   data/_state/d1-scan-cursor.json: 3510 h (146.3 d)
- `11:21:51`   data/audit/approvals.json: 3508 h (146.2 d)
- `11:21:51`   data/_alerts/frontrun-sniffer-alert-state.json: 3502 h (145.9 d)
- `11:21:51`   data/frontrun-sniffer-history.json: 3502 h (145.9 d)
- `11:21:51`   data/auction-crisis-alert-state.json: 3501 h (145.9 d)
- `11:21:51`   data/divergence-interpreted-state.json: 3499 h (145.8 d)
- `11:21:51`   data/a2a/threads/0805201645.json: 3496 h (145.7 d)
- `11:21:51`   data/a2a/registry.json: 3477 h (144.9 d)
- `11:21:51`   data/a2a/tasks.json: 3477 h (144.9 d)
- `11:21:51`   data/a2a/stalled.json: 3475 h (144.8 d)
- `11:21:51`   data/_state/fred-categories.json: 3419 h (142.5 d)
- `11:21:51`   data/warm/oecd/flow-triplets.json.gz: 3392 h (141.3 d)
- `11:21:51`   data/warm/portwatch/layer-choice.json: 3373 h (140.5 d)
- `11:21:51`   data/warm/archived-fred/_index.json: 3296 h (137.3 d)
- `11:21:51`   data/tv-bars-status.json: 3287 h (137.0 d)
- `11:21:51`   data/warm/tv-bars/_index.json: 3287 h (137.0 d)
- `11:21:51`   data/warm/tv-bars/_state.json: 3287 h (137.0 d)
- `11:21:51`   data/warm/nyfed-research/_manifest.json: 3258 h (135.7 d)
- `11:21:51`   data/providers/tape/cvd-daily.json: 3225 h (134.4 d)
- `11:21:51`   data/providers/finra/shortvol.json: 3225 h (134.4 d)
- `11:21:51`   data/tape-truth.json: 3225 h (134.4 d)
- `11:21:51`   data/industry-case.json: 3223 h (134.3 d)
- `11:21:51`   data/floor-audit/config.json: 3177 h (132.4 d)
- `11:21:51`   data/warm/worldbank-full/catalog.json.gz: 3082 h (128.4 d)
- `11:21:51`   data/warm/gdelt-full/_state/v1-queue.json.gz: 3055 h (127.3 d)
- `11:21:51`   data/tv-sources.json: 3047 h (127.0 d)
- `11:21:51`   data/macro-frontrun-sniffer.json: 2698 h (112.4 d)
- `11:21:51`   data/frontrun-sniffer.json: 2698 h (112.4 d)
- `11:21:51`   data/portfolio-manager-brief.json: 2692 h (112.2 d)
- `11:21:51`   data/wealth-plan-snapshot.json: 2686 h (111.9 d)
- `11:21:51`   data/alert-history.json: 2683 h (111.8 d)
- `11:21:51`   data/fomc-calibration.json: 2558 h (106.6 d)
- `11:21:51`   data/history/lev-etf-tilt.json: 2491 h (103.8 d)
- `11:21:51`   data/config/nyfed-pd-spec.json: 2489 h (103.7 d)
- `11:21:51`   data/providers/h41/WLRRAFOIAL.json: 2474 h (103.1 d)
- `11:21:51`   data/composite-snapshots.json: 2472 h (103.0 d)
- `11:21:51`   data/ath.json: 2467 h (102.8 d)
- `11:21:51`   data/auction-tenor-signals.json: 2463 h (102.6 d)
- `11:21:51`   data/credit-stress-history.json: 2461 h (102.5 d)
- `11:21:51`   data/insider-aggregate-history.json: 2461 h (102.5 d)
- `11:21:51` outputs that crossed the 7-day line since the Dec 29 run (7-8 d old): 3
- `11:21:51`   data/warm/bis/xru/latest-summary.json: 7.6 d
- `11:21:51`   data/warm/bis/catalog.json.gz: 7.1 d
- `11:21:51`   data/smart-wake.json: 7.0 d
- `11:21:51` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
- `11:21:51` watched: data/edge-discovery-graduated.json -> 240.3 h / 10.01 d (297 bytes)
- `11:21:51` watched: data/edge-discovery.json -> 72.3 h / 3.01 d (139 bytes)
- `11:21:51` watched: data/te-feed.json -> 224.9 h / 9.37 d (878866 bytes)
- `11:21:51` watched: data/warm/blackswan/stoxx_V2TX.json -> 224.9 h / 9.37 d (16867 bytes)
- `11:21:51` watched: data/early-warning/bankruptcies.json -> 222.8 h / 9.28 d (3940 bytes)
- `11:21:51` watched: data/early-warning/oil-flows.json -> 198.8 h / 8.29 d (5581 bytes)
- `11:21:51` watched: data/sec-cik-ticker-map.json -> 95.2 h / 3.97 d (149147 bytes)
- `11:21:51` watched: data/provider-fund-flow-research.json -> 469.3 h / 19.56 d (3769884 bytes)
- `11:21:52` watched: data/_state/ishares-product-map.json -> 7.4 h / 0.31 d (8385 bytes)
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:21:52` data/_fleet-monitor.json 8.9 h old: version 1.3.1 | at 2026-12-30T02:29:59.845508+00:00 | 2 finding(s) (Dec 29: symdir THROTTLED 37 throttles + DLQ_BACKLOG 5,762)
- `11:21:52`   {"lambda": "justhodl-ultimate-orchestrator", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 9, "errors": 0, "throttles": 2, "error_rate_pct": 0.0}
- `11:21:52`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 5794, "inflight": 0, "total": 5794}}
- `11:21:52` data/warm/fmp/manifest.json 11.7 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:21:52` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:21:52` age_h_bankruptcies: 222.8
- `11:21:52` age_h_edge-discovery: 72.3
- `11:21:52` age_h_edge-discovery-graduated: 240.3
- `11:21:52` age_h_ishares-product-map: 7.4
- `11:21:52` age_h_oil-flows: 198.8
- `11:21:52` age_h_provider-fund-flow-research: 469.3
- `11:21:52` age_h_sec-cik-ticker-map: 95.2
- `11:21:52` age_h_stoxx_V2TX: 224.9
- `11:21:52` age_h_te-feed: 224.9
- `11:21:52` alarms_in_alarm: none
- `11:21:52` anomaly_held: 0
- `11:21:52` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:21:52` backstop_age_h: -0.0
- `11:21:52` baseline_usd_day: 13.17
- `11:21:52` brake_line: None
- `11:21:52` budget_actual: 324.301
- `11:21:52` budget_forecast: 342.525
- `11:21:52` budget_limit: 600.0
- `11:21:52` budgets: JustHodl-Daily-Spend-Guard,JustHodl-Monthly-Hard-Cap-600
- `11:21:52` cap: 600.0
- `11:21:52` cap_source: budget
- `11:21:52` capped: 6
- `11:21:52` dead_retired: 25
- `11:21:52` engines_fresh: 822
- `11:21:52` engines_missed_two_slots: 36
- `11:21:52` event_kinds: {"anomaly": 2, "anomaly-release": 2}
- `11:21:52` events_since_19208: 4
- `11:21:52` gate_refused_landed: opportunity-calibrator,port-cargo
- `11:21:52` gate_refused_main_ahead: none
- `11:21:52` held_total: 6
- `11:21:52` meter_top: symdir $46.98; polygon-bank $2.73; finra-full $1.94; eia-bank $1.85; outcome-checker $1.25; fmp-walker $1.11
- `11:21:52` mode: enforce
- `11:21:52` monitor_findings: 2
- `11:21:52` mtd: 324.3
- `11:21:52` newly_dead: 3
- `11:21:52` out_dead: 195
- `11:21:52` out_fresh: 1505
- `11:21:52` out_missing: 23
- `11:21:52` out_stale: 93
- `11:21:52` outputs: 1816
- `11:21:52` projected_eom: 351.0
- `11:21:52` relay_marker_age_h: 1.5
- `11:21:52` s3_usd_recent: 2026-12-24 16.64; 2026-12-25 8.22; 2026-12-26 9.99; 2026-12-27 6.46; 2026-12-28 6.99
- `11:21:52` s3_watch_top: (no writer rows)
- `11:21:52` selftest_records: 4
- `11:21:52` stage: NORMAL
- `11:21:52` stage_since: 2026-12-25T20:11:26.538047+00:00
- `11:21:52` storage_day: 2026-12-29
- `11:21:52` storage_last_gb: 1573.389
- `11:21:52` storage_last_level: None
- `11:21:52` storage_live_partial_days: none
- `11:21:52` symdir_inv_36h: 20493
- `11:21:52` symdir_peak_hour: 1930
- `11:21:52` tv-bars_inv_36h: 0
- `11:21:52` version: 1.9.1
- `11:21:52` versioning: None
- `11:21:52` ✅ daily health status read; nothing changed (stage NORMAL, cap $600.0, MTD $324.301, forecast $342.525, CAP 6, ANOM 0, fresh outputs 1505 of 1816)

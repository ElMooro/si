# ops 18500 - daily health status 2026-12-25 (governor status + caps + s3_watch + events since ops 17109, output freshness, fleet-error-monitor, FMP hold; Friday, day 25 of December; read-only)

**Status:** success  
**Duration:** 15.5s  
**Finished:** 2026-12-25T11:20:58+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | backstop_age_h | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_17109 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | s3_watch_top | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 1.0 | 13.17 | 257.853 | 364.222 | 600.0 | 6 | 24 | 812 | 31 | {"engine-cap": 1, "release-cap": 1, "anomaly": 2, "anomaly-release": 2} | 6 | 6 | symdir $32.87; polygon-bank $2.24; finra-full $1.83; eia-bank $1.52; outcome-checker $1.21; fmp-walker $0.92 | enforce | 1 | 257.85 | 3 | 186 | 1473 | 23 | 116 | 1798 | 356.98 | 19.4 | 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23 | (no writer rows) | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-24 | 1539.496 | None | none | 1.8.0 | None |

## Log
## A. governor status

- `11:20:45` version 1.8.0 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:20:45` cap $600.0 (budget) | budget limit $600.0 actual $257.853 forecast $364.222
- `11:20:45` thresholds: {"baseline_usd_day": 13.17, "brake_at": 480.17, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 6.53, "freeze_at": 520.17, "freeze_line_floored": false, "frozen_eom": 298.68, "lag_buffer": 13.17, "mtd": 257.85, "projected_eom": 356.98, "reserve": 79.83, "residual_usd_day": 4.24, "sources": {"budget_actual": 257.853, "ce_mtd": 257.8526}}
- `11:20:45` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:20:45` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:20:45` anomaly held (ANOM): none
- `11:20:45` fuse: {"checked_at": "2026-12-25T10:07:37.779381+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.9, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 2.11], ["justhodl-polygon-bank", 0.37], ["justhodl-eia-bank", 0.12], ["justhodl-stock-screener", 0.09], ["justhodl-signal-harvester", 0.04], ["justhodl-ka-metrics", 0.04], ["justhodl-port-cargo", 0.03], ["justhodl-fundamental-graphs", 0.01]]}
- `11:20:45` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 32 functions ran, fleet $1.89/day; month-to-date top: justhodl-symdir $32.87, justhodl-polygon-bank $2.24, justhodl-finra-full $1.83"], "mode": "enforce", "mtd": 262.24, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 13.17, "brake_at": 480.13, "budget_forecast": 364.222, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 6.54, "freeze_at": 520.13, "freeze_line_floored": false, "frozen_eom": 303.11, "lag_buffer": 13.17, "mtd": 262.24, "projected_eom": 361.49, "reserve": 79.87, "residual_source": "median7", "residual_usd_day": 4.24, "sources": {"
- `11:20:45` cadence sentinel: {"checked": 964, "checked_at": "2026-12-25T00:07:37.752589+00:00", "day": "2026-12-25", "errors": [], "violators": []} | fixed entries: 0
- `11:20:45` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:20:45` meter: {"active": 32, "daily": {"2026-12-11": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [12.0, 9.6e-05], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [9.0, 4.6e-05], "benzinga-news-agent": [4.0, 4.4e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [7.0, 0.000331], "bond-indices-agent": [8.0, 0.000226], "census-economic-agent": [7.0, 0.000315], "cftc-futures-positioning-agent": [8.0, 0.000237], "chatgpt-agent-api": [6.0, 0.0], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000105], "dollar-strength-agent": [8.0, 0.000694], "eia-energy-agent": [1.0, 0.000104], "enhanced-repo-agent": [9.0, 0.0001], "fedliquidityapi": [
- `11:20:45` storage: day 2026-12-24 | versioning None | warn_days [] | trip_days None
- `11:20:45` storage last assessment: {"day": "2026-12-23", "delta_gb": 15.99, "delta_objects": 440607, "delta_pct": 1.05, "gb": 1539.496, "level": null, "objects": 14380872, "prev": "2026-12-22", "prev_gb": 1523.505, "reason": "growth +16.0 GB (+1.1%), +440607 objects over 2026-12-23"}
- `11:20:45` S3 line, last 10 days: 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15, 2026-12-23 $9.23  (at the Dec 24 run: Dec 20 $5.09, Dec 21 $5.94, Dec 22 $10.15)
- `11:20:45` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 22 $10.15 at the Dec 24 run - the search-library write burst); lifecycle / archive are Khalid's call
- `11:20:45` ⚠ S3 line $9.23 on 2026-12-23 - above the $6 line (Dec 22 $10.15 at the Dec 24 run - the search-library write burst); lifecycle / archive are Khalid's call
- `11:20:45` service spend 2026-12-19: total $11.82 | Amazon Simple Storage Service $5.93, AWS Lambda $4.94, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:45` service spend 2026-12-20: total $11.29 | AWS Lambda $5.27, Amazon Simple Storage Service $5.09, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:45` service spend 2026-12-21: total $11.23 | Amazon Simple Storage Service $5.94, AWS Lambda $4.36, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:45` service spend 2026-12-22: total $16.72 | Amazon Simple Storage Service $10.15, AWS Lambda $5.51, AmazonCloudWatch $0.50, Amazon DynamoDB $0.20, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:45` service spend 2026-12-23: total $14.70 | Amazon Simple Storage Service $9.23, AWS Lambda $4.52, AmazonCloudWatch $0.46, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:20:45` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:20:45` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:20:45` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:20:45` storage_selftest live days: {"2026-12-19": {"gb": 1491.43, "objects": 13135675}, "2026-12-20": {"gb": 1499.538, "objects": 13256878}, "2026-12-21": {"gb": 1507.851, "objects": 13369926}, "2026-12-22": {"gb": 1523.505, "objects": 13940265}, "2026-12-23": {"gb": 1539.496, "objects": 14380872}}
- `11:20:50` s3_watch (last hour of the bucket access log, priced per writer; holds nothing): {"ok": true, "reason": null, "hours": 1.0, "log_files": 1252, "read": 300, "who": [{"kind": "role", "name": "justhodl-symdir", "writes": 190, "reads": 41651, "usd": 0.0187}, {"kind": "role", "name": "justhodl-backend-agent", "writes": 528, "reads": 164, "usd": 0.0058}, {"kind": "role", "name": "fmp-fundamentals-agent", "writes": 197, "reads": 0, "usd": 0.0021}, {"kind": "role", "name": "justhodl-port-cargo", "writes": 161, "reads": 388, "usd": 0.0014}, {"kind": "role", "name": "justhodl-a2a-bus", "writes": 0, "reads": 1789, "usd": 0.0007}, {"kind": "role", "name": "justhodl-stock-screener", "writes": 0, "reads": 1375, "usd": 0.0006}, {"kind": "role", "name": "justhodl-buyback-heat", "writes": 0, "reads": 689, "usd": 0.0003}, {"kind": "role", "name": "justhodl-hot-money", "writes": 0, "reads": 765, "usd": 0.0003}, {"kind": "role", "name": "justhodl-signal-harvester", "writes": 0, "reads": 827, "usd": 0.0003}, {"kind": "role", "name": "justhodl-signal-scorecard", "writes": 0, "reads": 731, "usd": 0.0003}, {"kind": "role", "name": "justhodl-equity-research", "writes": 0, "reads": 550, "usd": 0.0002}, {"kind": "role", "name": "justhodl-regime-anomaly", "writes": 0, "reads": 424, "usd": 0.0002}, {"kind": "user", "name": "github-actions-justhodl", "writes": 0, "reads": 219, "usd": 0.0001}, {"kind": "role", "name": "justhodl-analytics-snapshot", "writes": 0, "reads": 344, "usd": 0.000
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:20:50` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:20:50` released: {"justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:20:50` month-to-date top 25: symdir $32.87, polygon-bank $2.24, finra-full $1.83, eia-bank $1.52, outcome-checker $1.21, fmp-walker $0.92, data-census $0.88, signal-genealogy $0.83, search-library $0.61, fmp-bank $0.61, institutions $0.59, bank-histories $0.56, thesis-engine $0.55, tradingview $0.53, katlin $0.53, ecb-deep $0.51, feed-catalog $0.50, wl-engines $0.50, flow-lookthrough $0.47, tv-bars $0.46
- `11:20:50` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 32.869)]
## C. governor event records since ops 17109 (2026-12-24 11:13 UTC), the relay marker, backstop state, alarm states

- `11:20:51` event records since the Dec 24 run: 6 | kinds {'engine-cap': 1, 'release-cap': 1, 'anomaly': 2, 'anomaly-release': 2} | newest spend-governor/events/20261224T143826.504628Z-anomaly-release.json
- `11:20:51`   20261224T143823.029127Z-engine-cap.json
- `11:20:51`   20261224T143823.688404Z-release-cap.json
- `11:20:51`   20261224T143824.569610Z-anomaly.json
- `11:20:51`   20261224T143825.148811Z-anomaly-release.json
- `11:20:51`   20261224T143825.989403Z-anomaly.json
- `11:20:51`   20261224T143826.504628Z-anomaly-release.json
- `11:20:51` ⚠ non-service records since the Dec 24 run: {'engine-cap': 1, 'release-cap': 1, 'anomaly': 2, 'anomaly-release': 2} - governor-alerts relayed six canary selftest records as #207-#212 at 15:54 Dec 24; anything else here is new - read the listing above
- `11:20:51` relay marker 19.4 h old: 3 relayed keys | {"last_key": "***.504628Z-anomaly-release.json", "updated": "2026-12-24T15:54:06.589128Z", "issues_opened": 6}
- `11:20:51` spend-governor/backstop.json 1.0 h old: {"checked_at": "2026-12-25T10:19:19.251549+00:00", "closures": 0, "month": "2026-12"}
- `11:20:51` spend-governor/backstop-flow.json 0.7 h old: {"at": "2026-12-25T10:37:38.403018+00:00", "checked_at": "2026-12-25T10:37:38.403018+00:00", "closures": 0, "misses": 0, "month": "2026-12"}
- `11:20:51` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:20:51` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:20:51` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:20:51` alarm justhodl-logs-ingestion-2gb-hour: OK since 2026-10-21 00:19:48.371000+00:00
- `11:20:51` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:20:51` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:20:51` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:20:51` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:20:51` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:20:51` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:20:51` manifest 2026-12-25T03:04:01.110267+00:00 (engine-manifest.v3): 918 engines with data/ keys of 1063 listed, 1798 declared data/ keys
- `11:20:57` outputs by tier: {'FRESH': 1473, 'STALE': 116, 'DEAD': 186, 'MISSING': 23} (Thu Dec 24, ops 17109: fresh 1510, stale 71, dead 184, missing 23 of 1,788 with 915 engines; Wed Dec 23: 1460 / 94 / 192 / 24 of 1,770)
- `11:20:57` SILENT engines - ALL outputs 54 h - 7 d old (Thu Dec 24: 31, the Sunday + Monday weeklies; Wed Dec 23: 28): 31
- `11:20:57`   liquidity-profile: 1 output(s) 157-157 h
- `11:20:57`   base-rates: 1 output(s) 141-141 h
- `11:20:57`   beaters-grader: 1 output(s) 140-140 h
- `11:20:57`   forward-returns: 1 output(s) 128-128 h
- `11:20:57`   symbol-dictionary: 1 output(s) 126-126 h
- `11:20:57`   xbrl-fundamentals: 2 output(s) 125-125 h
- `11:20:57`   spx-history: 1 output(s) 123-123 h
- `11:20:57`   gsi-calibrator: 1 output(s) 122-122 h
- `11:20:57`   jsi-calibrator: 1 output(s) 122-122 h
- `11:20:57`   gsi-horizons: 1 output(s) 122-122 h
- `11:20:57`   signal-orthogonality: 1 output(s) 122-122 h
- `11:20:57`   edge-discovery: 2 output(s) 120-120 h
- `11:20:57`   hiring-velocity: 1 output(s) 119-119 h
- `11:20:57`   provider-window-sentinel: 1 output(s) 117-117 h
- `11:20:57`   ma-target-predictor: 1 output(s) 117-117 h
- `11:20:57`   weekly-ai-review: 1 output(s) 117-117 h
- `11:20:57`   meta-improver: 1 output(s) 109-109 h
- `11:20:57`   te-feed: 1 output(s) 105-105 h
- `11:20:57`   fabrication-weekly: 1 output(s) 101-101 h
- `11:20:57`   playbook-engine: 2 output(s) 100-100 h
- `11:20:57`   13f-clone-alpha: 1 output(s) 99-99 h
- `11:20:57`   sec-bulk: 1 output(s) 98-98 h
- `11:20:57`   bis-crossborder: 1 output(s) 97-97 h
- `11:20:57`   seasonality: 1 output(s) 96-96 h
- `11:20:57`   buyback-scanner: 1 output(s) 95-95 h
- `11:20:57`   imf-full: 2 output(s) 95-95 h
- `11:20:57`   index-inclusion: 1 output(s) 94-94 h
- `11:20:57`   methodology-scout: 3 output(s) 81-81 h
- `11:20:57`   strategy-portfolio: 1 output(s) 80-80 h
- `11:20:57`   world-data: 3 output(s) 79-79 h
- `11:20:57`   asset-discovery: 1 output(s) 70-70 h
- `11:20:57` engines with at least one output < 30 h: 812 of 918 (Thu Dec 24: 831 of 915; Wed Dec 23: 810 of 908)
- `11:20:57` DEAD outputs (>= 7 d), oldest first, 186 total (Dec 24: 184, 17 of them retired engines' only; known: the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json (weekly honesty check, crossed Dec 24); te-feed.json (key 401) crosses on Dec 28):
- `11:20:57` of these, 24 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:20:57`   data/feedback-summary.json: 5639 h (234.9 d)
- `11:20:57`   data/user-watchlist.json: 5564 h (231.8 d)
- `11:20:57`   data/user-trades-stats.json: 5564 h (231.8 d)
- `11:20:57`   data/user-trades.json: 5564 h (231.8 d)
- `11:20:57`   data/carry-surface/alert-history.json: 4891 h (203.8 d)
- `11:20:57`   data/_alerts/convergence-radar-alerted.json: 4718 h (196.6 d)
- `11:20:57`   data/quiver-congress-cache.json: 4389 h (182.9 d)
- `11:20:57`   data/_cache/chokepoint-irreplaceability.json: 4220 h (175.8 d)
- `11:20:57`   data/khalid-config.json: 3935 h (164.0 d)
- `11:20:57`   data/_state/fleet-integrity-baseline.json: 3501 h (145.9 d)
- `11:20:57`   data/ecb-confidence.json: 3472 h (144.7 d)
- `11:20:57`   data/audit/inventory.json: 3422 h (142.6 d)
- `11:20:57`   data/calibration-snapshot.json: 3422 h (142.6 d)
- `11:20:57`   data/asymmetric-scorer.json: 3422 h (142.6 d)
- `11:20:57`   data/a2a/decisions.json: 3421 h (142.5 d)
- `11:20:57`   data/a2a/patches.json: 3416 h (142.3 d)
- `11:20:57`   data/a2a/cli-sessions.json: 3400 h (141.7 d)
- `11:20:57`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3394 h (141.4 d)
- `11:20:57`   data/macro-frontrun-sniffer-history.json: 3394 h (141.4 d)
- `11:20:57`   data/_state/d1-classification-cache.json: 3390 h (141.3 d)
- `11:20:57`   data/_state/d1-scan-cursor.json: 3390 h (141.3 d)
- `11:20:57`   data/audit/approvals.json: 3388 h (141.2 d)
- `11:20:57`   data/_alerts/frontrun-sniffer-alert-state.json: 3382 h (140.9 d)
- `11:20:57`   data/frontrun-sniffer-history.json: 3382 h (140.9 d)
- `11:20:57`   data/auction-crisis-alert-state.json: 3381 h (140.9 d)
- `11:20:57`   data/divergence-interpreted-state.json: 3379 h (140.8 d)
- `11:20:57`   data/a2a/threads/0805201645.json: 3376 h (140.7 d)
- `11:20:57`   data/a2a/registry.json: 3357 h (139.9 d)
- `11:20:57`   data/a2a/tasks.json: 3357 h (139.9 d)
- `11:20:57`   data/a2a/stalled.json: 3355 h (139.8 d)
- `11:20:57`   data/_state/fred-categories.json: 3299 h (137.5 d)
- `11:20:57`   data/warm/oecd/flow-triplets.json.gz: 3272 h (136.3 d)
- `11:20:57`   data/warm/portwatch/layer-choice.json: 3253 h (135.5 d)
- `11:20:57`   data/warm/archived-fred/_index.json: 3176 h (132.3 d)
- `11:20:57`   data/tv-bars-status.json: 3167 h (132.0 d)
- `11:20:57`   data/warm/tv-bars/_index.json: 3167 h (132.0 d)
- `11:20:57`   data/warm/tv-bars/_state.json: 3167 h (132.0 d)
- `11:20:57`   data/warm/nyfed-research/_manifest.json: 3138 h (130.7 d)
- `11:20:57`   data/providers/tape/cvd-daily.json: 3105 h (129.4 d)
- `11:20:57`   data/providers/finra/shortvol.json: 3105 h (129.4 d)
- `11:20:57`   data/tape-truth.json: 3105 h (129.4 d)
- `11:20:57`   data/industry-case.json: 3103 h (129.3 d)
- `11:20:57`   data/floor-audit/config.json: 3057 h (127.4 d)
- `11:20:57`   data/warm/worldbank-full/catalog.json.gz: 2962 h (123.4 d)
- `11:20:57`   data/tv-watchlists.json: 2944 h (122.7 d)
- `11:20:57`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2935 h (122.3 d)
- `11:20:57`   data/tv-sources.json: 2927 h (122.0 d)
- `11:20:57`   data/macro-frontrun-sniffer.json: 2578 h (107.4 d)
- `11:20:57`   data/frontrun-sniffer.json: 2578 h (107.4 d)
- `11:20:57`   data/portfolio-manager-brief.json: 2572 h (107.2 d)
- `11:20:57`   data/wealth-plan-snapshot.json: 2566 h (106.9 d)
- `11:20:57`   data/alert-history.json: 2563 h (106.8 d)
- `11:20:57`   data/fomc-calibration.json: 2438 h (101.6 d)
- `11:20:57`   data/history/lev-etf-tilt.json: 2371 h (98.8 d)
- `11:20:57`   data/config/nyfed-pd-spec.json: 2369 h (98.7 d)
- `11:20:57`   data/providers/h41/WLRRAFOIAL.json: 2354 h (98.1 d)
- `11:20:57`   data/composite-snapshots.json: 2352 h (98.0 d)
- `11:20:57`   data/ath.json: 2347 h (97.8 d)
- `11:20:57`   data/auction-tenor-signals.json: 2343 h (97.6 d)
- `11:20:57`   data/credit-stress-history.json: 2341 h (97.5 d)
- `11:20:57` outputs that crossed the 7-day line since the Dec 24 run (7-8 d old): 3
- `11:20:57`   data/equity-ftd.json: 7.8 d
- `11:20:57`   data/history/bond-crisis-analogs.json: 7.8 d
- `11:20:57`   data/warm/bis/xru/monthly.json.gz: 7.6 d
- `11:20:57` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:20:58` data/_fleet-monitor.json 8.8 h old: version 1.3.1 | at 2026-12-25T02:29:55.639605+00:00 | 1 finding(s)
- `11:20:58`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 5082, "inflight": 0, "total": 5082}}
- `11:20:58` data/warm/fmp/manifest.json 11.7 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:20:58` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:20:58` alarms_in_alarm: none
- `11:20:58` anomaly_held: 0
- `11:20:58` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:20:58` backstop_age_h: 1.0
- `11:20:58` baseline_usd_day: 13.17
- `11:20:58` budget_actual: 257.853
- `11:20:58` budget_forecast: 364.222
- `11:20:58` cap: 600.0
- `11:20:58` capped: 6
- `11:20:58` dead_retired: 24
- `11:20:58` engines_fresh: 812
- `11:20:58` engines_missed_two_slots: 31
- `11:20:58` event_kinds: {"engine-cap": 1, "release-cap": 1, "anomaly": 2, "anomaly-release": 2}
- `11:20:58` events_since_17109: 6
- `11:20:58` held_total: 6
- `11:20:58` meter_top: symdir $32.87; polygon-bank $2.24; finra-full $1.83; eia-bank $1.52; outcome-checker $1.21; fmp-walker $0.92
- `11:20:58` mode: enforce
- `11:20:58` monitor_findings: 1
- `11:20:58` mtd: 257.85
- `11:20:58` newly_dead: 3
- `11:20:58` out_dead: 186
- `11:20:58` out_fresh: 1473
- `11:20:58` out_missing: 23
- `11:20:58` out_stale: 116
- `11:20:58` outputs: 1798
- `11:20:58` projected_eom: 356.98
- `11:20:58` relay_marker_age_h: 19.4
- `11:20:58` s3_usd_recent: 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15; 2026-12-23 9.23
- `11:20:58` s3_watch_top: (no writer rows)
- `11:20:58` stage: NORMAL
- `11:20:58` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:20:58` storage_day: 2026-12-24
- `11:20:58` storage_last_gb: 1539.496
- `11:20:58` storage_last_level: None
- `11:20:58` storage_live_partial_days: none
- `11:20:58` version: 1.8.0
- `11:20:58` versioning: None
- `11:20:58` ✅ daily health status read; nothing changed (stage NORMAL, MTD $257.853, forecast $364.222, CAP 6, ANOM 0, fresh outputs 1473 of 1798)

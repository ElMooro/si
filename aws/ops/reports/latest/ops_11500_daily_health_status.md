# ops 11500 - daily health status 2026-12-19 (governor status + caps + events since ops 10800, output freshness, fleet-error-monitor, FMP hold; Saturday, day 19 of December; read-only)

**Status:** success  
**Duration:** 7.7s  
**Finished:** 2026-12-19T11:18:38+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_10800 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 10.63 | 174.443 | 318.908 | 600.0 | 6 | 801 | 43 | {} | 0 | 6 | symdir $27.50; polygon-bank $4.14; eia-bank $2.85; finra-full $1.50; outcome-checker $1.16; data-census $1.05 | enforce | 1 | 174.44 | 1 | 163 | 1418 | 24 | 107 | 1712 | 318.24 | 75.2 | 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94; 2026-12-16 9.03; 2026-12-17 8.17 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-18 | 1479.558 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:18:32` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:32` cap $600.0 (budget) | budget limit $600.0 actual $174.443 forecast $318.908
- `11:18:32` thresholds: {"baseline_usd_day": 10.63, "brake_at": 518.16, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 12.53, "freeze_at": 558.16, "freeze_line_floored": false, "frozen_eom": 206.28, "lag_buffer": 10.63, "mtd": 174.44, "projected_eom": 318.24, "reserve": 41.84, "residual_usd_day": 1.69, "sources": {"budget_actual": 174.443, "ce_mtd": 169.8339}}
- `11:18:32` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:18:32` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:18:32` anomaly held (ANOM): none
- `11:18:32` fuse: {"checked_at": "2026-12-19T11:07:37.663900+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 3.73, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.49], ["justhodl-polygon-bank", 0.92], ["justhodl-eia-bank", 0.9], ["justhodl-signal-scorecard", 0.17], ["justhodl-cycle-features", 0.07], ["justhodl-snb", 0.06], ["justhodl-apac-leadlag", 0.04], ["justhodl-sdmx-walker", 0.03]]}
- `11:18:32` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 25 functions ran, fleet $3.73/day; month-to-date top: justhodl-symdir $27.50, justhodl-polygon-bank $4.14, justhodl-eia-bank $2.85"], "mode": "enforce", "mtd": 174.44, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 10.63, "brake_at": 518.15, "budget_forecast": 318.908, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 12.54, "freeze_at": 558.15, "freeze_line_floored": false, "frozen_eom": 206.29, "lag_buffer": 10.63, "mtd": 174.44, "projected_eom": 318.32, "reserve": 41.85, "residual_source": "min7", "residual_usd_day": 1.69, "sources": {"budg
- `11:18:32` cadence sentinel: {"checked": 953, "checked_at": "2026-12-19T00:07:38.174287+00:00", "day": "2026-12-19", "errors": [], "violators": []} | fixed entries: 0
- `11:18:32` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:18:32` meter: {"active": 25, "daily": {"2026-12-05": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.0001], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 3.1e-05], "benzinga-news-agent": [3.0, 3.9e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [6.0, 0.000286], "bond-indices-agent": [7.0, 0.000511], "census-economic-agent": [6.0, 0.000413], "cftc-futures-positioning-agent": [7.0, 0.000157], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.3e-05], "daily-liquidity-report": [1.0, 8.5e-05], "dollar-strength-agent": [7.0, 0.000596], "eia-energy-agent": [1.0, 6.4e-05], "enhanced-repo-agent": [8.0, 5.1e-05], "fedliquidityapi": [10
- `11:18:32` storage: day 2026-12-18 | versioning None | warn_days None | trip_days None
- `11:18:32` storage last assessment: {"day": "2026-12-17", "delta_gb": -3.42, "delta_objects": 149170, "delta_pct": -0.23, "gb": 1479.558, "level": null, "objects": 12886753, "prev": "2026-12-16", "prev_gb": 1482.976, "reason": "growth -3.4 GB (-0.2%), +149170 objects over 2026-12-17"}
- `11:18:32` S3 line, last 10 days: 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17  (Dec 11-15 at the Dec 18 run: $6.25 / $6.86 / $6.32 / $7.01 / $6.94; the record stopped at Dec 15 then)
- `11:18:32` ⚠ S3 line $6.94 on 2026-12-15 - above the $6 line; the session week's bank fills; Khalid's call
- `11:18:32` ⚠ S3 line $9.03 on 2026-12-16 - above the $6 line; the session week's bank fills; Khalid's call
- `11:18:32` ⚠ S3 line $8.17 on 2026-12-17 - above the $6 line; the session week's bank fills; Khalid's call
- `11:18:32` service spend 2026-12-13: total $12.43 | Amazon Simple Storage Service $6.32, AWS Lambda $5.00, AmazonCloudWatch $0.46, Amazon DynamoDB $0.17, AWS Key Management Service $0.13, AWS Secrets Manager $0.12
- `11:18:32` service spend 2026-12-14: total $11.36 | Amazon Simple Storage Service $7.01, AWS Lambda $3.44, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon DynamoDB $0.11, Amazon EC2 Container Registry  $0.09
- `11:18:32` service spend 2026-12-15: total $13.91 | Amazon Simple Storage Service $6.94, AWS Lambda $5.89, AmazonCloudWatch $0.44, Amazon DynamoDB $0.17, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:18:32` service spend 2026-12-16: total $15.41 | Amazon Simple Storage Service $9.03, AWS Lambda $5.33, AmazonCloudWatch $0.44, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:18:32` service spend 2026-12-17: total $13.75 | Amazon Simple Storage Service $8.17, AWS Lambda $4.69, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:32` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:32` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:33` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:33` storage_selftest live days: {"2026-12-13": {"gb": 1457.409, "objects": 12238207}, "2026-12-14": {"gb": 1451.122, "objects": 12377654}, "2026-12-15": {"gb": 1486.81, "objects": 12592539}, "2026-12-16": {"gb": 1482.976, "objects": 12737583}, "2026-12-17": {"gb": 1479.558, "objects": 12886753}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:33` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:33` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:18:33` month-to-date top 25: symdir $27.50, polygon-bank $4.14, eia-bank $2.85, finra-full $1.50, outcome-checker $1.16, data-census $1.05, signal-genealogy $0.89, fmp-walker $0.84, bank-histories $0.54, thesis-engine $0.54, feed-catalog $0.50, katlin $0.46, tv-bars $0.46, wl-engines $0.46, institutions $0.46, tradingview $0.45, fmp-bank $0.44, flow-lookthrough $0.43, bank-factors $0.42, ecb-deep $0.37
- `11:18:33` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 27.503)]
## C. governor event records since ops 10800 (2026-12-18 11:13 UTC), the relay marker, alarm states

- `11:18:33` event records since the Dec 18 run: 0 | kinds {} | newest -
- `11:18:33` relay marker 75.2 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:18:34` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:18:34` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:18:34` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:18:34` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:18:34` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:18:34` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:18:34` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:18:34` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:18:34` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:34` manifest 2026-12-19T07:20:07.485875+00:00 (engine-manifest.v3): 895 engines with data/ keys of 1034 listed, 1712 declared data/ keys
- `11:18:38` outputs by tier: {'FRESH': 1418, 'STALE': 107, 'DEAD': 163, 'MISSING': 24} (Fri Dec 18, ops 10800: fresh 1408, stale 103, dead 163, missing 24 of 1,698 with 892 engines; Thu Dec 17: 1397 / 102 / 161 / 24)
- `11:18:38` SILENT engines - ALL outputs 54 h - 7 d old (Fri Dec 18: 40, Sunday weekly set at 117-157 h + Monday set at 94-101 h; Thu Dec 17: 36): 43
- `11:18:38` ⚠ 43 engines silent two daily slots on a Saturday morning (Fri Dec 18 read 40; the Sunday weekly set is at the 7-day edge today and may cross into DEAD before it turns over tomorrow) - check the list below for a daily engine that stopped
- `11:18:38`   base-rates: 1 output(s) 165-165 h
- `11:18:38`   spx-beaters: 1 output(s) 165-165 h
- `11:18:38`   beaters-grader: 1 output(s) 164-164 h
- `11:18:38`   forward-returns: 1 output(s) 152-152 h
- `11:18:38`   symbol-dictionary: 1 output(s) 150-150 h
- `11:18:38`   xbrl-fundamentals: 2 output(s) 149-149 h
- `11:18:38`   spx-history: 1 output(s) 147-147 h
- `11:18:38`   alpha-calibrator: 2 output(s) 146-146 h
- `11:18:38`   gsi-calibrator: 1 output(s) 146-146 h
- `11:18:38`   jsi-calibrator: 1 output(s) 146-146 h
- `11:18:38`   gsi-horizons: 1 output(s) 146-146 h
- `11:18:38`   edge-discovery: 2 output(s) 144-144 h
- `11:18:38`   fast-filings: 1 output(s) 143-143 h
- `11:18:38`   bagger-engine: 1 output(s) 143-143 h
- `11:18:38`   strategy-portfolio: 1 output(s) 143-143 h
- `11:18:38`   hiring-velocity: 1 output(s) 143-143 h
- `11:18:38`   provider-window-sentinel: 1 output(s) 141-141 h
- `11:18:38`   ma-target-predictor: 1 output(s) 141-141 h
- `11:18:38`   weekly-ai-review: 1 output(s) 141-141 h
- `11:18:38`   meta-improver: 1 output(s) 133-133 h
- `11:18:38`   fabrication-weekly: 1 output(s) 125-125 h
- `11:18:38`   playbook-engine: 2 output(s) 124-124 h
- `11:18:38`   13f-clone-alpha: 1 output(s) 123-123 h
- `11:18:38`   sec-bulk: 1 output(s) 122-122 h
- `11:18:38`   bis-crossborder: 1 output(s) 121-121 h
- `11:18:38`   seasonality: 1 output(s) 120-120 h
- `11:18:38`   smart-money-13f: 1 output(s) 120-120 h
- `11:18:38`   buyback-scanner: 1 output(s) 119-119 h
- `11:18:38`   index-inclusion: 1 output(s) 118-118 h
- `11:18:38`   whales: 1 output(s) 118-118 h
- `11:18:38`   signal-orthogonality: 1 output(s) 111-111 h
- `11:18:38`   methodology-scout: 3 output(s) 105-105 h
- `11:18:38`   fundamental-census: 4 output(s) 101-101 h
- `11:18:38`   signal-halflife: 2 output(s) 97-97 h
- `11:18:38`   imf-full: 2 output(s) 96-96 h
- `11:18:38`   nyfed-dealer-survey: 1 output(s) 91-91 h
- `11:18:38`   inventory-drawdown: 1 output(s) 84-84 h
- `11:18:38`   capital-inflows-countries: 1 output(s) 84-84 h
- `11:18:38`   world-data: 3 output(s) 79-79 h
- `11:18:38`   etf-census: 2 output(s) 77-77 h
- `11:18:38`   fi-census: 2 output(s) 76-76 h
- `11:18:38`   asset-discovery: 1 output(s) 70-70 h
- `11:18:38`   brain-compiler: 1 output(s) 70-70 h
- `11:18:38` engines with at least one output < 30 h: 801 of 895 (Fri Dec 18: 799 of 892; Thu Dec 17: 800 of 890)
- `11:18:38` DEAD outputs (>= 7 d), oldest first, 163 total (Dec 18: 163; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:18:38`   data/feedback-summary.json: 5495 h (228.9 d)
- `11:18:38`   data/user-watchlist.json: 5420 h (225.8 d)
- `11:18:38`   data/user-trades-stats.json: 5420 h (225.8 d)
- `11:18:38`   data/user-trades.json: 5420 h (225.8 d)
- `11:18:38`   data/carry-surface/alert-history.json: 4747 h (197.8 d)
- `11:18:38`   data/_alerts/convergence-radar-alerted.json: 4574 h (190.6 d)
- `11:18:38`   data/quiver-congress-cache.json: 4245 h (176.9 d)
- `11:18:38`   data/_cache/chokepoint-irreplaceability.json: 4076 h (169.8 d)
- `11:18:38`   data/ka-config.json: 3791 h (158.0 d)
- `11:18:38`   data/khalid-config.json: 3791 h (158.0 d)
- `11:18:38`   data/_state/fleet-integrity-baseline.json: 3357 h (139.9 d)
- `11:18:38`   data/ecb-confidence.json: 3328 h (138.7 d)
- `11:18:38`   data/audit/inventory.json: 3278 h (136.6 d)
- `11:18:38`   data/calibration-snapshot.json: 3278 h (136.6 d)
- `11:18:38`   data/asymmetric-scorer.json: 3278 h (136.6 d)
- `11:18:38`   data/a2a/decisions.json: 3277 h (136.5 d)
- `11:18:38`   data/a2a/patches.json: 3272 h (136.3 d)
- `11:18:38`   data/a2a/cli-sessions.json: 3256 h (135.7 d)
- `11:18:38`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3250 h (135.4 d)
- `11:18:38`   data/macro-frontrun-sniffer-history.json: 3250 h (135.4 d)
- `11:18:38`   data/_state/d1-classification-cache.json: 3246 h (135.3 d)
- `11:18:38`   data/_state/d1-scan-cursor.json: 3246 h (135.3 d)
- `11:18:38`   data/audit/approvals.json: 3244 h (135.2 d)
- `11:18:38`   data/_alerts/frontrun-sniffer-alert-state.json: 3238 h (134.9 d)
- `11:18:38`   data/frontrun-sniffer-history.json: 3238 h (134.9 d)
- `11:18:38`   data/auction-crisis-alert-state.json: 3237 h (134.9 d)
- `11:18:38`   data/divergence-interpreted-state.json: 3235 h (134.8 d)
- `11:18:38`   data/a2a/threads/0805201645.json: 3232 h (134.7 d)
- `11:18:38`   data/a2a/registry.json: 3213 h (133.9 d)
- `11:18:38`   data/a2a/tasks.json: 3213 h (133.9 d)
- `11:18:38`   data/a2a/stalled.json: 3211 h (133.8 d)
- `11:18:38`   data/_state/fred-categories.json: 3155 h (131.5 d)
- `11:18:38`   data/warm/oecd/flow-triplets.json.gz: 3128 h (130.3 d)
- `11:18:38`   data/warm/portwatch/layer-choice.json: 3109 h (129.5 d)
- `11:18:38`   data/warm/archived-fred/_index.json: 3032 h (126.3 d)
- `11:18:38`   data/tv-bars-status.json: 3023 h (126.0 d)
- `11:18:38`   data/warm/tv-bars/_index.json: 3023 h (126.0 d)
- `11:18:38`   data/warm/tv-bars/_state.json: 3023 h (126.0 d)
- `11:18:38`   data/warm/nyfed-research/_manifest.json: 2994 h (124.7 d)
- `11:18:38`   data/providers/tape/cvd-daily.json: 2960 h (123.4 d)
- `11:18:38`   data/providers/finra/shortvol.json: 2960 h (123.4 d)
- `11:18:38`   data/tape-truth.json: 2960 h (123.4 d)
- `11:18:38`   data/industry-case.json: 2959 h (123.3 d)
- `11:18:38`   data/floor-audit/config.json: 2913 h (121.4 d)
- `11:18:38`   data/warm/worldbank-full/catalog.json.gz: 2818 h (117.4 d)
- `11:18:38`   data/tv-watchlists.json: 2800 h (116.7 d)
- `11:18:38`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2791 h (116.3 d)
- `11:18:38`   data/tv-sources.json: 2783 h (116.0 d)
- `11:18:38`   data/macro-frontrun-sniffer.json: 2434 h (101.4 d)
- `11:18:38`   data/frontrun-sniffer.json: 2434 h (101.4 d)
- `11:18:38`   data/portfolio-manager-brief.json: 2428 h (101.2 d)
- `11:18:38`   data/wealth-plan-snapshot.json: 2422 h (100.9 d)
- `11:18:38`   data/alert-history.json: 2419 h (100.8 d)
- `11:18:38`   data/fomc-calibration.json: 2294 h (95.6 d)
- `11:18:38`   data/history/lev-etf-tilt.json: 2227 h (92.8 d)
- `11:18:38`   data/config/nyfed-pd-spec.json: 2225 h (92.7 d)
- `11:18:38`   data/providers/h41/WLRRAFOIAL.json: 2210 h (92.1 d)
- `11:18:38`   data/composite-snapshots.json: 2208 h (92.0 d)
- `11:18:38`   data/ath.json: 2203 h (91.8 d)
- `11:18:38`   data/auction-tenor-signals.json: 2199 h (91.6 d)
- `11:18:38` outputs that crossed the 7-day line since the Dec 18 run (7-8 d old): 1
- `11:18:38`   data/warm/early-warning/private-raises.json.gz: 7.3 d
- `11:18:38` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:18:38` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-19T02:29:59.585149+00:00 | 1 finding(s)
- `11:18:38`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3831, "inflight": 0, "total": 3831}}
- `11:18:38` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:18:38` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:18:38` alarms_in_alarm: none
- `11:18:38` anomaly_held: 0
- `11:18:38` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:18:38` baseline_usd_day: 10.63
- `11:18:38` budget_actual: 174.443
- `11:18:38` budget_forecast: 318.908
- `11:18:38` cap: 600.0
- `11:18:38` capped: 6
- `11:18:38` engines_fresh: 801
- `11:18:38` engines_missed_two_slots: 43
- `11:18:38` event_kinds: {}
- `11:18:38` events_since_10800: 0
- `11:18:38` held_total: 6
- `11:18:38` meter_top: symdir $27.50; polygon-bank $4.14; eia-bank $2.85; finra-full $1.50; outcome-checker $1.16; data-census $1.05
- `11:18:38` mode: enforce
- `11:18:38` monitor_findings: 1
- `11:18:38` mtd: 174.44
- `11:18:38` newly_dead: 1
- `11:18:38` out_dead: 163
- `11:18:38` out_fresh: 1418
- `11:18:38` out_missing: 24
- `11:18:38` out_stale: 107
- `11:18:38` outputs: 1712
- `11:18:38` projected_eom: 318.24
- `11:18:38` relay_marker_age_h: 75.2
- `11:18:38` s3_usd_recent: 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94; 2026-12-16 9.03; 2026-12-17 8.17
- `11:18:38` stage: NORMAL
- `11:18:38` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:18:38` storage_day: 2026-12-18
- `11:18:38` storage_last_gb: 1479.558
- `11:18:38` storage_last_level: None
- `11:18:38` storage_live_partial_days: none
- `11:18:38` version: 1.6.1
- `11:18:38` versioning: None
- `11:18:38` ✅ daily health status read; nothing changed (stage NORMAL, MTD $174.443, forecast $318.908, CAP 6, ANOM 0, fresh outputs 1418 of 1712)

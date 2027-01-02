# ops 15809 - daily health status 2026-12-23 (governor status + caps + events since ops 15407, output freshness, fleet-error-monitor, FMP hold; Wednesday, day 23 of December; read-only)

**Status:** success  
**Duration:** 7.6s  
**Finished:** 2026-12-23T11:17:44+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_15407 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 12.12 | 224.51 | 330.716 | 600.0 | 6 | 17 | 810 | 28 | {} | 0 | 6 | symdir $37.30; polygon-bank $5.11; eia-bank $3.49; finra-full $2.29; outcome-checker $1.19; data-census $1.08 | enforce | 1 | 224.51 | 9 | 192 | 1460 | 24 | 94 | 1770 | 340.03 | 171.1 | 2026-12-17 8.17; 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-22 | 1507.851 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:17:38` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:17:38` cap $600.0 (budget) | budget limit $600.0 actual $224.51 forecast $330.716
- `11:17:38` thresholds: {"baseline_usd_day": 12.12, "brake_at": 510.15, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 8.53, "freeze_at": 550.15, "freeze_line_floored": false, "frozen_eom": 264.36, "lag_buffer": 12.12, "mtd": 224.51, "projected_eom": 340.03, "reserve": 49.85, "residual_usd_day": 3.25, "sources": {"budget_actual": 224.51, "ce_mtd": 224.5099}}
- `11:17:38` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:17:38` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:17:38` anomaly held (ANOM): none
- `11:17:38` fuse: {"checked_at": "2026-12-23T11:07:37.766732+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.27, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-polygon-bank", 0.92], ["justhodl-eia-bank", 0.61], ["justhodl-symdir", 0.21], ["justhodl-cycle-features", 0.2], ["justhodl-signal-scorecard", 0.17], ["justhodl-snb", 0.07], ["justhodl-apac-leadlag", 0.03], ["justhodl-sdmx-walker", 0.02]]}
- `11:17:38` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 25 functions ran, fleet $2.27/day; month-to-date top: justhodl-symdir $37.30, justhodl-polygon-bank $5.11, justhodl-eia-bank $3.49"], "mode": "enforce", "mtd": 224.51, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 12.12, "brake_at": 510.13, "budget_forecast": 330.716, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 8.54, "freeze_at": 550.13, "freeze_line_floored": false, "frozen_eom": 264.38, "lag_buffer": 12.12, "mtd": 224.51, "projected_eom": 340.12, "reserve": 49.87, "residual_source": "min7", "residual_usd_day": 3.25, "sources": {"budge
- `11:17:38` cadence sentinel: {"checked": 974, "checked_at": "2026-12-23T00:07:37.733723+00:00", "day": "2026-12-23", "errors": [], "violators": []} | fixed entries: 0
- `11:17:38` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:17:38` meter: {"active": 25, "daily": {"2026-12-09": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.000107], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 3.6e-05], "benzinga-news-agent": [3.0, 3e-05], "bls-employment-api-v2": [1.0, 3.7e-05], "bls-labor-agent": [6.0, 0.000288], "bond-indices-agent": [7.0, 0.000742], "census-economic-agent": [6.0, 0.000266], "cftc-futures-positioning-agent": [9.0, 0.000251], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.4e-05], "daily-liquidity-report": [1.0, 9.7e-05], "dollar-strength-agent": [9.0, 0.000772], "eia-energy-agent": [1.0, 6.9e-05], "enhanced-repo-agent": [8.0, 7.7e-05], "fedliquidityapi": [9.
- `11:17:38` storage: day 2026-12-22 | versioning None | warn_days None | trip_days None
- `11:17:38` storage last assessment: {"day": "2026-12-21", "delta_gb": 8.31, "delta_objects": 113048, "delta_pct": 0.55, "gb": 1507.851, "level": null, "objects": 13369926, "prev": "2026-12-20", "prev_gb": 1499.538, "reason": "growth +8.3 GB (+0.6%), +113048 objects over 2026-12-21"}
- `11:17:38` S3 line, last 10 days: 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94  (at the Dec 22 run: Dec 18 $6.37, Dec 19 $5.93, Dec 20 $5.09)
- `11:17:38` service spend 2026-12-17: total $13.77 | Amazon Simple Storage Service $8.17, AWS Lambda $4.69, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:38` service spend 2026-12-18: total $14.88 | AWS Lambda $7.56, Amazon Simple Storage Service $6.37, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:38` service spend 2026-12-19: total $11.82 | Amazon Simple Storage Service $5.93, AWS Lambda $4.94, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:38` service spend 2026-12-20: total $11.29 | AWS Lambda $5.27, Amazon Simple Storage Service $5.09, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:38` service spend 2026-12-21: total $11.23 | Amazon Simple Storage Service $5.94, AWS Lambda $4.36, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:38` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:38` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:39` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:17:39` storage_selftest live days: {"2026-12-17": {"gb": 1479.558, "objects": 12886753}, "2026-12-18": {"gb": 1485.966, "objects": 13012725}, "2026-12-19": {"gb": 1491.43, "objects": 13135675}, "2026-12-20": {"gb": 1499.538, "objects": 13256878}, "2026-12-21": {"gb": 1507.851, "objects": 13369926}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:17:39` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:17:39` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:17:39` month-to-date top 25: symdir $37.30, polygon-bank $5.11, eia-bank $3.49, finra-full $2.29, outcome-checker $1.19, data-census $1.08, fmp-walker $1.03, signal-genealogy $0.99, bank-histories $0.66, search-library $0.64, thesis-engine $0.61, katlin $0.59, tradingview $0.58, ecb-deep $0.54, fmp-bank $0.54, flow-lookthrough $0.54, wl-engines $0.53, institutions $0.52, feed-catalog $0.50, bank-factors $0.49
- `11:17:39` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 37.303)]
## C. governor event records since ops 15407 (2026-12-22 11:13 UTC), the relay marker, alarm states

- `11:17:39` event records since the Dec 22 run: 0 | kinds {} | newest -
- `11:17:39` relay marker 171.1 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:17:39` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:17:39` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:17:39` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:17:39` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:17:39` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:17:39` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:17:39` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:17:39` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:17:39` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:17:39` manifest 2026-12-23T07:35:45.814969+00:00 (engine-manifest.v3): 908 engines with data/ keys of 1049 listed, 1770 declared data/ keys
- `11:17:43` outputs by tier: {'FRESH': 1460, 'STALE': 94, 'DEAD': 192, 'MISSING': 24} (Tue Dec 22, ops 15407: fresh 1473, stale 83, dead 183, missing 24 of 1,763 with 906 engines; Mon Dec 21: 1282 / 238 / 184 / 24 of 1,728; last Wednesday Dec 16: ops 13205 reading)
- `11:17:43` SILENT engines - ALL outputs 54 h - 7 d old (Tue Dec 22: 21, all on their own cadence; Mon Dec 21: 98): 28
- `11:17:43`   equity-ftd: 1 output(s) 140-140 h
- `11:17:43`   crypto-emergence: 1 output(s) 132-132 h
- `11:17:43`   naaim: 1 output(s) 114-114 h
- `11:17:43`   liquidity-profile: 1 output(s) 109-109 h
- `11:17:43`   base-rates: 1 output(s) 93-93 h
- `11:17:43`   spx-beaters: 1 output(s) 93-93 h
- `11:17:43`   beaters-grader: 1 output(s) 92-92 h
- `11:17:43`   ici-flows: 1 output(s) 88-88 h
- `11:17:43`   forward-returns: 1 output(s) 80-80 h
- `11:17:43`   symbol-dictionary: 1 output(s) 78-78 h
- `11:17:43`   xbrl-fundamentals: 2 output(s) 77-77 h
- `11:17:43`   spx-history: 1 output(s) 75-75 h
- `11:17:43`   alpha-calibrator: 2 output(s) 74-74 h
- `11:17:43`   gsi-calibrator: 1 output(s) 74-74 h
- `11:17:43`   jsi-calibrator: 1 output(s) 74-74 h
- `11:17:43`   gsi-horizons: 1 output(s) 74-74 h
- `11:17:43`   signal-orthogonality: 1 output(s) 74-74 h
- `11:17:43`   edge-discovery: 2 output(s) 72-72 h
- `11:17:43`   portwatch: 2 output(s) 72-72 h
- `11:17:43`   bagger-engine: 1 output(s) 71-71 h
- `11:17:43`   hiring-velocity: 1 output(s) 71-71 h
- `11:17:43`   trade-map: 1 output(s) 70-70 h
- `11:17:43`   provider-window-sentinel: 1 output(s) 69-69 h
- `11:17:43`   ma-target-predictor: 1 output(s) 69-69 h
- `11:17:43`   weekly-ai-review: 1 output(s) 69-69 h
- `11:17:43`   meta-improver: 1 output(s) 61-61 h
- `11:17:43`   nasdaq-datalink-agent: 1 output(s) 58-58 h
- `11:17:43`   te-feed: 1 output(s) 57-57 h
- `11:17:43` engines with at least one output < 30 h: 810 of 908 (Tue Dec 22: 815 of 906; Mon Dec 21: 730 of 898)
- `11:17:43` DEAD outputs (>= 7 d), oldest first, 192 total (Dec 22: 183, incl. the four fundamental-census documents crossed Dec 22 (cron 1st/15th, next Jan 1), fast-filings (retired Dec 14), 13f-security-master, korea-trade releases, ishares-product-map, china-money panel + four early-warning series crossed Dec 21 (all write-on-change, owners running - ops 13207); the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13, Khalid's key decision), sec-midas-agg, library/_reviewed, early-warning/oil-flows crossed Dec 20; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:17:43` of these, 17 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:17:43`   data/feedback-summary.json: 5590 h (232.9 d)
- `11:17:43`   data/user-watchlist.json: 5516 h (229.8 d)
- `11:17:43`   data/user-trades-stats.json: 5516 h (229.8 d)
- `11:17:43`   data/user-trades.json: 5516 h (229.8 d)
- `11:17:43`   data/carry-surface/alert-history.json: 4843 h (201.8 d)
- `11:17:43`   data/_alerts/convergence-radar-alerted.json: 4670 h (194.6 d)
- `11:17:43`   data/quiver-congress-cache.json: 4341 h (180.9 d)
- `11:17:43`   data/_cache/chokepoint-irreplaceability.json: 4172 h (173.8 d)
- `11:17:43`   data/ka-config.json: 3887 h (162.0 d)
- `11:17:43`   data/khalid-config.json: 3887 h (162.0 d)
- `11:17:43`   data/_state/fleet-integrity-baseline.json: 3453 h (143.9 d)
- `11:17:43`   data/ecb-confidence.json: 3424 h (142.7 d)
- `11:17:43`   data/audit/inventory.json: 3374 h (140.6 d)
- `11:17:43`   data/calibration-snapshot.json: 3374 h (140.6 d)
- `11:17:43`   data/asymmetric-scorer.json: 3374 h (140.6 d)
- `11:17:43`   data/a2a/decisions.json: 3373 h (140.5 d)
- `11:17:43`   data/a2a/patches.json: 3368 h (140.3 d)
- `11:17:43`   data/a2a/cli-sessions.json: 3352 h (139.7 d)
- `11:17:43`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3346 h (139.4 d)
- `11:17:43`   data/macro-frontrun-sniffer-history.json: 3346 h (139.4 d)
- `11:17:43`   data/_state/d1-classification-cache.json: 3342 h (139.3 d)
- `11:17:43`   data/_state/d1-scan-cursor.json: 3342 h (139.3 d)
- `11:17:43`   data/audit/approvals.json: 3340 h (139.2 d)
- `11:17:43`   data/_alerts/frontrun-sniffer-alert-state.json: 3334 h (138.9 d)
- `11:17:43`   data/frontrun-sniffer-history.json: 3334 h (138.9 d)
- `11:17:43`   data/auction-crisis-alert-state.json: 3333 h (138.9 d)
- `11:17:43`   data/divergence-interpreted-state.json: 3331 h (138.8 d)
- `11:17:43`   data/a2a/threads/0805201645.json: 3328 h (138.7 d)
- `11:17:43`   data/a2a/registry.json: 3309 h (137.9 d)
- `11:17:43`   data/a2a/tasks.json: 3309 h (137.9 d)
- `11:17:43`   data/a2a/stalled.json: 3307 h (137.8 d)
- `11:17:43`   data/_state/fred-categories.json: 3251 h (135.5 d)
- `11:17:43`   data/warm/oecd/flow-triplets.json.gz: 3224 h (134.3 d)
- `11:17:43`   data/warm/portwatch/layer-choice.json: 3205 h (133.5 d)
- `11:17:43`   data/warm/archived-fred/_index.json: 3128 h (130.3 d)
- `11:17:43`   data/tv-bars-status.json: 3119 h (130.0 d)
- `11:17:43`   data/warm/tv-bars/_index.json: 3119 h (130.0 d)
- `11:17:43`   data/warm/tv-bars/_state.json: 3119 h (130.0 d)
- `11:17:43`   data/warm/nyfed-research/_manifest.json: 3090 h (128.7 d)
- `11:17:43`   data/providers/tape/cvd-daily.json: 3056 h (127.4 d)
- `11:17:43`   data/providers/finra/shortvol.json: 3056 h (127.4 d)
- `11:17:43`   data/tape-truth.json: 3056 h (127.4 d)
- `11:17:43`   data/industry-case.json: 3055 h (127.3 d)
- `11:17:43`   data/floor-audit/config.json: 3009 h (125.4 d)
- `11:17:43`   data/warm/worldbank-full/catalog.json.gz: 2914 h (121.4 d)
- `11:17:43`   data/tv-watchlists.json: 2896 h (120.7 d)
- `11:17:43`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2887 h (120.3 d)
- `11:17:43`   data/tv-sources.json: 2879 h (120.0 d)
- `11:17:43`   data/macro-frontrun-sniffer.json: 2530 h (105.4 d)
- `11:17:43`   data/frontrun-sniffer.json: 2530 h (105.4 d)
- `11:17:43`   data/portfolio-manager-brief.json: 2524 h (105.2 d)
- `11:17:43`   data/wealth-plan-snapshot.json: 2518 h (104.9 d)
- `11:17:43`   data/alert-history.json: 2515 h (104.8 d)
- `11:17:43`   data/fomc-calibration.json: 2390 h (99.6 d)
- `11:17:43`   data/history/lev-etf-tilt.json: 2323 h (96.8 d)
- `11:17:43`   data/config/nyfed-pd-spec.json: 2321 h (96.7 d)
- `11:17:43`   data/providers/h41/WLRRAFOIAL.json: 2306 h (96.1 d)
- `11:17:43`   data/composite-snapshots.json: 2304 h (96.0 d)
- `11:17:43`   data/ath.json: 2299 h (95.8 d)
- `11:17:43`   data/auction-tenor-signals.json: 2295 h (95.6 d)
- `11:17:43` outputs that crossed the 7-day line since the Dec 22 run (7-8 d old): 9
- `11:17:43`   data/capital-inflows-countries.json: 7.5 d
- `11:17:43`   data/early-warning/china-fx.json: 7.3 d
- `11:17:43`   data/warm/early-warning/china-fx.json.gz: 7.3 d
- `11:17:43`   data/early-warning/machinery-orders.json: 7.3 d
- `11:17:43`   data/warm/early-warning/machinery-orders.json.gz: 7.3 d
- `11:17:43`   data/etf-census-matrix.json: 7.2 d
- `11:17:43`   data/etf-census.json: 7.2 d
- `11:17:43`   data/fi-census-matrix.json: 7.2 d
- `11:17:43`   data/fi-census.json: 7.2 d
- `11:17:43` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:17:43` data/_fleet-monitor.json 8.8 h old: version 1.3.1 | at 2026-12-23T02:30:00.534620+00:00 | 1 finding(s)
- `11:17:43`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 4500, "inflight": 0, "total": 4500}}
- `11:17:44` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:17:44` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:17:44` alarms_in_alarm: none
- `11:17:44` anomaly_held: 0
- `11:17:44` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:17:44` baseline_usd_day: 12.12
- `11:17:44` budget_actual: 224.51
- `11:17:44` budget_forecast: 330.716
- `11:17:44` cap: 600.0
- `11:17:44` capped: 6
- `11:17:44` dead_retired: 17
- `11:17:44` engines_fresh: 810
- `11:17:44` engines_missed_two_slots: 28
- `11:17:44` event_kinds: {}
- `11:17:44` events_since_15407: 0
- `11:17:44` held_total: 6
- `11:17:44` meter_top: symdir $37.30; polygon-bank $5.11; eia-bank $3.49; finra-full $2.29; outcome-checker $1.19; data-census $1.08
- `11:17:44` mode: enforce
- `11:17:44` monitor_findings: 1
- `11:17:44` mtd: 224.51
- `11:17:44` newly_dead: 9
- `11:17:44` out_dead: 192
- `11:17:44` out_fresh: 1460
- `11:17:44` out_missing: 24
- `11:17:44` out_stale: 94
- `11:17:44` outputs: 1770
- `11:17:44` projected_eom: 340.03
- `11:17:44` relay_marker_age_h: 171.1
- `11:17:44` s3_usd_recent: 2026-12-17 8.17; 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94
- `11:17:44` stage: NORMAL
- `11:17:44` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:17:44` storage_day: 2026-12-22
- `11:17:44` storage_last_gb: 1507.851
- `11:17:44` storage_last_level: None
- `11:17:44` storage_live_partial_days: none
- `11:17:44` version: 1.6.1
- `11:17:44` versioning: None
- `11:17:44` ✅ daily health status read; nothing changed (stage NORMAL, MTD $224.51, forecast $330.716, CAP 6, ANOM 0, fresh outputs 1460 of 1770)

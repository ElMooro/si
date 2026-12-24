# ops 17109 - daily health status 2026-12-24 (governor status + caps + events since ops 15809, output freshness, fleet-error-monitor, FMP hold; Thursday, day 24 of December; read-only)

**Status:** success  
**Duration:** 5.3s  
**Finished:** 2026-12-24T11:18:16+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_15809 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 12.12 | 236.046 | 339.343 | 600.0 | 6 | 24 | 831 | 31 | {"service-spend": 1, "storage-growth": 1} | 2 | 6 | symdir $39.17; polygon-bank $5.36; eia-bank $3.64; finra-full $2.29; outcome-checker $1.20; fmp-walker $1.10 | enforce | 1 | 236.05 | 1 | 184 | 1510 | 23 | 71 | 1788 | 339.44 | 10.5 | 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-23 | 1523.505 | warn | none | 1.7.2 | None |

## Log
## A. governor status

- `11:18:12` version 1.7.2 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:12` cap $600.0 (budget) | budget limit $600.0 actual $236.046 forecast $339.343
- `11:18:12` thresholds: {"baseline_usd_day": 12.12, "brake_at": 529.65, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 7.53, "freeze_at": 569.65, "freeze_line_floored": false, "frozen_eom": 256.39, "lag_buffer": 12.12, "mtd": 236.05, "projected_eom": 339.44, "reserve": 30.35, "residual_usd_day": 1.09, "sources": {"budget_actual": 236.046, "ce_mtd": 228.5006}}
- `11:18:12` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:18:12` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:18:12` anomaly held (ANOM): none
- `11:18:12` fuse: {"checked_at": "2026-12-24T10:07:37.837649+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.78, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.06], ["justhodl-polygon-bank", 0.92], ["justhodl-eia-bank", 0.29], ["justhodl-stock-screener", 0.23], ["justhodl-signal-harvester", 0.05], ["securities-banking-agent", 0.03], ["volatility-monitor-agent", 0.03], ["dollar-strength-agent", 0.02]]}
- `11:18:12` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 27 functions ran, fleet $2.94/day; month-to-date top: justhodl-symdir $39.17, justhodl-polygon-bank $5.36, justhodl-eia-bank $3.64"], "mode": "enforce", "mtd": 236.05, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 12.12, "brake_at": 529.64, "budget_forecast": 339.343, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 7.54, "freeze_at": 569.64, "freeze_line_floored": false, "frozen_eom": 256.4, "lag_buffer": 12.12, "mtd": 236.05, "projected_eom": 339.53, "reserve": 30.36, "residual_source": "min7", "residual_usd_day": 1.09, "sources": {"budget
- `11:18:12` cadence sentinel: {"checked": 978, "checked_at": "2026-12-24T00:07:37.720548+00:00", "day": "2026-12-24", "errors": [], "violators": []} | fixed entries: 0
- `11:18:12` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:18:12` meter: {"active": 27, "daily": {"2026-12-10": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [24.0, 0.000198], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [13.0, 4.4e-05], "benzinga-news-agent": [3.0, 2.7e-05], "bls-employment-api-v2": [1.0, 3.7e-05], "bls-labor-agent": [13.0, 0.001778], "bond-indices-agent": [14.0, 0.000904], "census-economic-agent": [13.0, 0.000401], "cftc-futures-positioning-agent": [5.0, 0.000141], "chatgpt-agent-api": [12.0, 1e-06], "coinmarketcap-agent": [2.0, 1.3e-05], "daily-liquidity-report": [1.0, 0.000104], "dollar-strength-agent": [12.0, 0.001247], "eia-energy-agent": [1.0, 5.5e-05], "enhanced-repo-agent": [15.0, 0.00012], "fedliquid
- `11:18:12` storage: day 2026-12-23 | versioning None | warn_days [] | trip_days None
- `11:18:12` storage last assessment: {"day": "2026-12-22", "delta_gb": 15.65, "delta_objects": 570339, "delta_pct": 1.04, "gb": 1523.505, "level": "warn", "objects": 13940265, "prev": "2026-12-21", "prev_gb": 1507.851, "reason": "growth +15.7 GB (+1.0%), +570339 objects over 2026-12-22"}
- `11:18:12` ⚠ storage last assessment level warn: growth +15.7 GB (+1.0%), +570339 objects over 2026-12-22
- `11:18:12` S3 line, last 10 days: 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09, 2026-12-21 $5.94, 2026-12-22 $10.15  (at the Dec 23 run: Dec 19 $5.93, Dec 20 $5.09, Dec 21 $5.94)
- `11:18:12` ⚠ S3 line $10.15 on 2026-12-22 - above the $6 line (Dec 21 $5.94 at the Dec 23 run); the bank fills; lifecycle / archive are Khalid's call
- `11:18:12` service spend 2026-12-18: total $14.88 | AWS Lambda $7.56, Amazon Simple Storage Service $6.37, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:12` service spend 2026-12-19: total $11.82 | Amazon Simple Storage Service $5.93, AWS Lambda $4.94, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:12` service spend 2026-12-20: total $11.29 | AWS Lambda $5.27, Amazon Simple Storage Service $5.09, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:12` service spend 2026-12-21: total $11.23 | Amazon Simple Storage Service $5.94, AWS Lambda $4.36, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:12` service spend 2026-12-22: total $16.72 | Amazon Simple Storage Service $10.15, AWS Lambda $5.51, AmazonCloudWatch $0.50, Amazon DynamoDB $0.20, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:12` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:12` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:13` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:13` storage_selftest live days: {"2026-12-18": {"gb": 1485.966, "objects": 13012725}, "2026-12-19": {"gb": 1491.43, "objects": 13135675}, "2026-12-20": {"gb": 1499.538, "objects": 13256878}, "2026-12-21": {"gb": 1507.851, "objects": 13369926}, "2026-12-22": {"gb": 1523.505, "objects": 13940265}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:13` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:13` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:18:13` month-to-date top 25: symdir $39.17, polygon-bank $5.36, eia-bank $3.64, finra-full $2.29, outcome-checker $1.20, fmp-walker $1.10, data-census $1.09, signal-genealogy $1.01, search-library $0.74, institutions $0.70, bank-histories $0.69, thesis-engine $0.65, katlin $0.64, tradingview $0.64, wl-engines $0.60, ecb-deep $0.58, fmp-bank $0.58, flow-lookthrough $0.56, bank-factors $0.55, feed-catalog $0.50
- `11:18:13` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 39.171)]
## C. governor event records since ops 15809 (2026-12-23 11:13 UTC), the relay marker, alarm states

- `11:18:13` event records since the Dec 23 run: 2 | kinds {'service-spend': 1, 'storage-growth': 1} | newest spend-governor/events/20261223T220737.726971Z-storage-growth.json
- `11:18:13`   20261223T220737.726971Z-storage-growth.json
- `11:18:13` ⚠ non-service records since the Dec 23 run: {'storage-growth': 1} - governor-alerts opened NO issue in this window (four green runs), so these are not yet on GitHub; read the listing above
- `11:18:13` relay marker 10.5 h old: 3 relayed keys | {"last_key": "***.726971Z-storage-growth.json", "updated": "2026-12-24T00:45:12.292230Z", "issues_opened": 2}
- `11:18:13` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:18:13` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:18:13` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:18:13` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:18:13` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:18:13` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:18:13` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:18:13` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:18:13` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:13` manifest 2026-12-24T04:20:38.105071+00:00 (engine-manifest.v3): 915 engines with data/ keys of 1058 listed, 1788 declared data/ keys
- `11:18:16` outputs by tier: {'FRESH': 1510, 'STALE': 71, 'DEAD': 184, 'MISSING': 23} (Wed Dec 23, ops 15809: fresh 1460, stale 94, dead 192, missing 24 of 1,770 with 908 engines; Tue Dec 22: 1473 / 83 / 183 / 24 of 1,763; last Thursday Dec 17: ops 13506 reading)
- `11:18:16` SILENT engines - ALL outputs 54 h - 7 d old (Wed Dec 23: 28, the Sunday weeklies past 54 h; Tue Dec 22: 21): 31
- `11:18:16` ⚠ 31 engines silent two daily slots on a Thursday morning (Wed Dec 23 read 28) - check the list below for a daily engine that stopped
- `11:18:16`   equity-ftd: 1 output(s) 164-164 h
- `11:18:16`   liquidity-profile: 1 output(s) 133-133 h
- `11:18:16`   base-rates: 1 output(s) 117-117 h
- `11:18:16`   beaters-grader: 1 output(s) 116-116 h
- `11:18:16`   forward-returns: 1 output(s) 104-104 h
- `11:18:16`   symbol-dictionary: 1 output(s) 102-102 h
- `11:18:16`   xbrl-fundamentals: 2 output(s) 101-101 h
- `11:18:16`   spx-history: 1 output(s) 99-99 h
- `11:18:16`   gsi-calibrator: 1 output(s) 98-98 h
- `11:18:16`   jsi-calibrator: 1 output(s) 98-98 h
- `11:18:16`   gsi-horizons: 1 output(s) 98-98 h
- `11:18:16`   signal-orthogonality: 1 output(s) 98-98 h
- `11:18:16`   edge-discovery: 2 output(s) 96-96 h
- `11:18:16`   hiring-velocity: 1 output(s) 95-95 h
- `11:18:16`   provider-window-sentinel: 1 output(s) 93-93 h
- `11:18:16`   ma-target-predictor: 1 output(s) 93-93 h
- `11:18:16`   weekly-ai-review: 1 output(s) 93-93 h
- `11:18:16`   meta-improver: 1 output(s) 85-85 h
- `11:18:16`   te-feed: 1 output(s) 81-81 h
- `11:18:16`   fabrication-weekly: 1 output(s) 77-77 h
- `11:18:16`   playbook-engine: 2 output(s) 76-76 h
- `11:18:16`   13f-clone-alpha: 1 output(s) 75-75 h
- `11:18:16`   sec-bulk: 1 output(s) 74-74 h
- `11:18:16`   bis-crossborder: 1 output(s) 73-73 h
- `11:18:16`   seasonality: 1 output(s) 72-72 h
- `11:18:16`   buyback-scanner: 1 output(s) 71-71 h
- `11:18:16`   imf-full: 2 output(s) 71-71 h
- `11:18:16`   index-inclusion: 1 output(s) 70-70 h
- `11:18:16`   methodology-scout: 3 output(s) 57-57 h
- `11:18:16`   strategy-portfolio: 1 output(s) 55-55 h
- `11:18:16`   world-data: 3 output(s) 55-55 h
- `11:18:16` engines with at least one output < 30 h: 831 of 915 (Wed Dec 23: 810 of 908; Tue Dec 22: 815 of 906)
- `11:18:16` DEAD outputs (>= 7 d), oldest first, 184 total (Dec 23: 192, incl. capital-inflows-countries + the four etf/fi-census documents (cron 2nd/16th, next Jan 2) + china-fx / machinery-orders early-warning pairs crossed Dec 23; the four fundamental-census documents crossed Dec 22 (cron 1st/15th, next Jan 1), fast-filings (retired Dec 14), 13f-security-master, korea-trade releases, ishares-product-map, china-money panel + four early-warning series crossed Dec 21 (all write-on-change, owners running - ops 13207); the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13, Khalid's key decision), sec-midas-agg, library/_reviewed, early-warning/oil-flows crossed Dec 20; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:18:16` of these, 24 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:18:16`   data/feedback-summary.json: 5615 h (233.9 d)
- `11:18:16`   data/user-watchlist.json: 5540 h (230.8 d)
- `11:18:16`   data/user-trades-stats.json: 5540 h (230.8 d)
- `11:18:16`   data/user-trades.json: 5540 h (230.8 d)
- `11:18:16`   data/carry-surface/alert-history.json: 4867 h (202.8 d)
- `11:18:16`   data/_alerts/convergence-radar-alerted.json: 4694 h (195.6 d)
- `11:18:16`   data/quiver-congress-cache.json: 4365 h (181.9 d)
- `11:18:16`   data/_cache/chokepoint-irreplaceability.json: 4196 h (174.8 d)
- `11:18:16`   data/khalid-config.json: 3911 h (163.0 d)
- `11:18:16`   data/_state/fleet-integrity-baseline.json: 3477 h (144.9 d)
- `11:18:16`   data/ecb-confidence.json: 3448 h (143.7 d)
- `11:18:16`   data/audit/inventory.json: 3398 h (141.6 d)
- `11:18:16`   data/calibration-snapshot.json: 3398 h (141.6 d)
- `11:18:16`   data/asymmetric-scorer.json: 3398 h (141.6 d)
- `11:18:16`   data/a2a/decisions.json: 3397 h (141.5 d)
- `11:18:16`   data/a2a/patches.json: 3392 h (141.3 d)
- `11:18:16`   data/a2a/cli-sessions.json: 3376 h (140.7 d)
- `11:18:16`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3370 h (140.4 d)
- `11:18:16`   data/macro-frontrun-sniffer-history.json: 3370 h (140.4 d)
- `11:18:16`   data/_state/d1-classification-cache.json: 3366 h (140.3 d)
- `11:18:16`   data/_state/d1-scan-cursor.json: 3366 h (140.3 d)
- `11:18:16`   data/audit/approvals.json: 3364 h (140.2 d)
- `11:18:16`   data/_alerts/frontrun-sniffer-alert-state.json: 3358 h (139.9 d)
- `11:18:16`   data/frontrun-sniffer-history.json: 3358 h (139.9 d)
- `11:18:16`   data/auction-crisis-alert-state.json: 3357 h (139.9 d)
- `11:18:16`   data/divergence-interpreted-state.json: 3355 h (139.8 d)
- `11:18:16`   data/a2a/threads/0805201645.json: 3352 h (139.7 d)
- `11:18:16`   data/a2a/registry.json: 3333 h (138.9 d)
- `11:18:16`   data/a2a/tasks.json: 3333 h (138.9 d)
- `11:18:16`   data/a2a/stalled.json: 3331 h (138.8 d)
- `11:18:16`   data/_state/fred-categories.json: 3275 h (136.5 d)
- `11:18:16`   data/warm/oecd/flow-triplets.json.gz: 3248 h (135.3 d)
- `11:18:16`   data/warm/portwatch/layer-choice.json: 3229 h (134.5 d)
- `11:18:16`   data/warm/archived-fred/_index.json: 3152 h (131.3 d)
- `11:18:16`   data/tv-bars-status.json: 3143 h (131.0 d)
- `11:18:16`   data/warm/tv-bars/_index.json: 3143 h (131.0 d)
- `11:18:16`   data/warm/tv-bars/_state.json: 3143 h (131.0 d)
- `11:18:16`   data/warm/nyfed-research/_manifest.json: 3114 h (129.7 d)
- `11:18:16`   data/providers/tape/cvd-daily.json: 3080 h (128.4 d)
- `11:18:16`   data/providers/finra/shortvol.json: 3080 h (128.4 d)
- `11:18:16`   data/tape-truth.json: 3080 h (128.4 d)
- `11:18:16`   data/industry-case.json: 3079 h (128.3 d)
- `11:18:16`   data/floor-audit/config.json: 3033 h (126.4 d)
- `11:18:16`   data/warm/worldbank-full/catalog.json.gz: 2938 h (122.4 d)
- `11:18:16`   data/tv-watchlists.json: 2920 h (121.7 d)
- `11:18:16`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2911 h (121.3 d)
- `11:18:16`   data/tv-sources.json: 2903 h (121.0 d)
- `11:18:16`   data/macro-frontrun-sniffer.json: 2554 h (106.4 d)
- `11:18:16`   data/frontrun-sniffer.json: 2554 h (106.4 d)
- `11:18:16`   data/portfolio-manager-brief.json: 2548 h (106.2 d)
- `11:18:16`   data/wealth-plan-snapshot.json: 2542 h (105.9 d)
- `11:18:16`   data/alert-history.json: 2539 h (105.8 d)
- `11:18:16`   data/fomc-calibration.json: 2414 h (100.6 d)
- `11:18:16`   data/history/lev-etf-tilt.json: 2347 h (97.8 d)
- `11:18:16`   data/config/nyfed-pd-spec.json: 2345 h (97.7 d)
- `11:18:16`   data/providers/h41/WLRRAFOIAL.json: 2330 h (97.1 d)
- `11:18:16`   data/composite-snapshots.json: 2328 h (97.0 d)
- `11:18:16`   data/ath.json: 2323 h (96.8 d)
- `11:18:16`   data/auction-tenor-signals.json: 2319 h (96.6 d)
- `11:18:16`   data/credit-stress-history.json: 2317 h (96.5 d)
- `11:18:16` outputs that crossed the 7-day line since the Dec 23 run (7-8 d old): 1
- `11:18:16`   data/risk-reward/calibration.json: 7.1 d
- `11:18:16` MISSING declared outputs (23): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:18:16` data/_fleet-monitor.json 8.8 h old: version 1.3.1 | at 2026-12-24T02:29:58.464782+00:00 | 1 finding(s)
- `11:18:16`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 4785, "inflight": 0, "total": 4785}}
- `11:18:16` data/warm/fmp/manifest.json 4.3 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:18:16` data/warm/fmp-bank/manifest.json 8.3 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:18:16` alarms_in_alarm: none
- `11:18:16` anomaly_held: 0
- `11:18:16` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:18:16` baseline_usd_day: 12.12
- `11:18:16` budget_actual: 236.046
- `11:18:16` budget_forecast: 339.343
- `11:18:16` cap: 600.0
- `11:18:16` capped: 6
- `11:18:16` dead_retired: 24
- `11:18:16` engines_fresh: 831
- `11:18:16` engines_missed_two_slots: 31
- `11:18:16` event_kinds: {"service-spend": 1, "storage-growth": 1}
- `11:18:16` events_since_15809: 2
- `11:18:16` held_total: 6
- `11:18:16` meter_top: symdir $39.17; polygon-bank $5.36; eia-bank $3.64; finra-full $2.29; outcome-checker $1.20; fmp-walker $1.10
- `11:18:16` mode: enforce
- `11:18:16` monitor_findings: 1
- `11:18:16` mtd: 236.05
- `11:18:16` newly_dead: 1
- `11:18:16` out_dead: 184
- `11:18:16` out_fresh: 1510
- `11:18:16` out_missing: 23
- `11:18:16` out_stale: 71
- `11:18:16` outputs: 1788
- `11:18:16` projected_eom: 339.44
- `11:18:16` relay_marker_age_h: 10.5
- `11:18:16` s3_usd_recent: 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09; 2026-12-21 5.94; 2026-12-22 10.15
- `11:18:16` stage: NORMAL
- `11:18:16` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:18:16` storage_day: 2026-12-23
- `11:18:16` storage_last_gb: 1523.505
- `11:18:16` storage_last_level: warn
- `11:18:16` storage_live_partial_days: none
- `11:18:16` version: 1.7.2
- `11:18:16` versioning: None
- `11:18:16` ✅ daily health status read; nothing changed (stage NORMAL, MTD $236.046, forecast $339.343, CAP 6, ANOM 0, fresh outputs 1510 of 1788)

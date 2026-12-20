# ops 13204 - daily health status 2026-12-20 (governor status + caps + events since ops 11500, output freshness, fleet-error-monitor, FMP hold; Sunday, day 20 of December; read-only)

**Status:** success  
**Duration:** 5.7s  
**Finished:** 2026-12-20T11:17:59+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_11500 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 11.59 | 184.236 | 320.871 | 600.0 | 6 | 731 | 32 | {} | 0 | 6 | symdir $28.76; polygon-bank $4.41; eia-bank $2.99; finra-full $1.79; outcome-checker $1.16; data-census $1.06 | enforce | 1 | 184.24 | 11 | 174 | 1287 | 24 | 242 | 1727 | 329.4 | 99.1 | 2026-12-14 7.01; 2026-12-15 6.94; 2026-12-16 9.03; 2026-12-17 8.17; 2026-12-18 6.37 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-19 | 1485.966 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:17:55` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:17:55` cap $600.0 (budget) | budget limit $600.0 actual $184.236 forecast $320.871
- `11:17:55` thresholds: {"baseline_usd_day": 11.59, "brake_at": 522.72, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 11.53, "freeze_at": 562.72, "freeze_line_floored": false, "frozen_eom": 211.52, "lag_buffer": 11.59, "mtd": 184.24, "projected_eom": 329.4, "reserve": 37.28, "residual_usd_day": 1.36, "sources": {"budget_actual": 184.236, "ce_mtd": 184.2365}}
- `11:17:55` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:17:55` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:17:55` anomaly held (ANOM): none
- `11:17:55` fuse: {"checked_at": "2026-12-20T11:07:37.785458+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 4.15, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.77], ["justhodl-polygon-bank", 1.37], ["justhodl-eia-bank", 0.63], ["justhodl-signal-scorecard", 0.13], ["justhodl-cycle-features", 0.06], ["justhodl-snb", 0.06], ["justhodl-apac-leadlag", 0.04], ["justhodl-sdmx-walker", 0.02]]}
- `11:17:55` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 25 functions ran, fleet $4.15/day; month-to-date top: justhodl-symdir $28.76, justhodl-polygon-bank $4.41, justhodl-eia-bank $2.99"], "mode": "enforce", "mtd": 184.24, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 11.59, "brake_at": 522.71, "budget_forecast": 320.871, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 11.54, "freeze_at": 562.71, "freeze_line_floored": false, "frozen_eom": 211.53, "lag_buffer": 11.59, "mtd": 184.24, "projected_eom": 329.48, "reserve": 37.29, "residual_source": "min7", "residual_usd_day": 1.36, "sources": {"budg
- `11:17:55` cadence sentinel: {"checked": 957, "checked_at": "2026-12-20T00:07:37.922808+00:00", "day": "2026-12-20", "errors": [], "violators": []} | fixed entries: 0
- `11:17:55` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:17:55` meter: {"active": 25, "daily": {"2026-12-06": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.000104], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 3.3e-05], "benzinga-news-agent": [2.0, 2.6e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [6.0, 0.0003], "bond-indices-agent": [7.0, 0.000474], "census-economic-agent": [6.0, 0.000175], "cftc-futures-positioning-agent": [7.0, 0.000187], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.4e-05], "daily-liquidity-report": [1.0, 6.8e-05], "dollar-strength-agent": [7.0, 0.000658], "eia-energy-agent": [1.0, 6.2e-05], "enhanced-repo-agent": [8.0, 7.9e-05], "fedliquidityapi": [9.
- `11:17:55` storage: day 2026-12-19 | versioning None | warn_days None | trip_days None
- `11:17:55` storage last assessment: {"day": "2026-12-18", "delta_gb": 6.41, "delta_objects": 125972, "delta_pct": 0.43, "gb": 1485.966, "level": null, "objects": 13012725, "prev": "2026-12-17", "prev_gb": 1479.558, "reason": "growth +6.4 GB (+0.4%), +125972 objects over 2026-12-18"}
- `11:17:55` S3 line, last 10 days: 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37  (at the Dec 19 run: Dec 15 $6.94, Dec 16 $9.03, Dec 17 $8.17)
- `11:17:55` ⚠ S3 line $6.94 on 2026-12-15 - above the $6 line (Dec 16 $9.03 / Dec 17 $8.17 at the Dec 19 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:17:55` ⚠ S3 line $9.03 on 2026-12-16 - above the $6 line (Dec 16 $9.03 / Dec 17 $8.17 at the Dec 19 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:17:55` ⚠ S3 line $8.17 on 2026-12-17 - above the $6 line (Dec 16 $9.03 / Dec 17 $8.17 at the Dec 19 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:17:55` ⚠ S3 line $6.37 on 2026-12-18 - above the $6 line (Dec 16 $9.03 / Dec 17 $8.17 at the Dec 19 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:17:55` service spend 2026-12-14: total $11.36 | Amazon Simple Storage Service $7.01, AWS Lambda $3.44, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon DynamoDB $0.11, Amazon EC2 Container Registry  $0.09
- `11:17:55` service spend 2026-12-15: total $13.91 | Amazon Simple Storage Service $6.94, AWS Lambda $5.89, AmazonCloudWatch $0.44, Amazon DynamoDB $0.17, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:17:55` service spend 2026-12-16: total $15.41 | Amazon Simple Storage Service $9.03, AWS Lambda $5.33, AmazonCloudWatch $0.44, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:17:55` service spend 2026-12-17: total $13.77 | Amazon Simple Storage Service $8.17, AWS Lambda $4.69, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:55` service spend 2026-12-18: total $14.88 | AWS Lambda $7.56, Amazon Simple Storage Service $6.37, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:17:55` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:55` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:55` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:17:55` storage_selftest live days: {"2026-12-14": {"gb": 1451.122, "objects": 12377654}, "2026-12-15": {"gb": 1486.81, "objects": 12592539}, "2026-12-16": {"gb": 1482.976, "objects": 12737583}, "2026-12-17": {"gb": 1479.558, "objects": 12886753}, "2026-12-18": {"gb": 1485.966, "objects": 13012725}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:17:55` engine cap $50.0/month | overrides {'justhodl-symdir': 75.0} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:17:55` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:17:55` month-to-date top 25: symdir $28.76, polygon-bank $4.41, eia-bank $2.99, finra-full $1.79, outcome-checker $1.16, data-census $1.06, signal-genealogy $0.91, fmp-walker $0.88, thesis-engine $0.57, bank-histories $0.57, katlin $0.53, feed-catalog $0.50, wl-engines $0.50, institutions $0.49, tradingview $0.47, tv-bars $0.46, fmp-bank $0.46, flow-lookthrough $0.45, bank-factors $0.43, ecb-deep $0.40
- `11:17:55` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 28.76)]
## C. governor event records since ops 11500 (2026-12-19 11:13 UTC), the relay marker, alarm states

- `11:17:56` event records since the Dec 19 run: 0 | kinds {} | newest -
- `11:17:56` relay marker 99.1 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:17:56` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:17:56` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:17:56` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:17:56` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:17:56` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:17:56` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:17:56` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:17:56` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:17:56` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:17:56` manifest 2026-12-20T10:35:26.155102+00:00 (engine-manifest.v3): 898 engines with data/ keys of 1037 listed, 1727 declared data/ keys
- `11:17:58` outputs by tier: {'FRESH': 1287, 'STALE': 242, 'DEAD': 174, 'MISSING': 24} (Sat Dec 19, ops 11500: fresh 1418, stale 107, dead 163, missing 24 of 1,712 with 895 engines; Fri Dec 18: 1408 / 103 / 163 / 24)
- `11:17:58` SILENT engines - ALL outputs 54 h - 7 d old (Sat Dec 19: 43, Sat/Sun weekly set at 141-165 h + Monday set at 118-125 h; Fri Dec 18: 40): 32
- `11:17:58`   fast-filings: 1 output(s) 167-167 h
- `11:17:58`   bagger-engine: 1 output(s) 167-167 h
- `11:17:58`   strategy-portfolio: 1 output(s) 167-167 h
- `11:17:58`   hiring-velocity: 1 output(s) 167-167 h
- `11:17:58`   provider-window-sentinel: 1 output(s) 165-165 h
- `11:17:58`   ma-target-predictor: 1 output(s) 165-165 h
- `11:17:58`   weekly-ai-review: 1 output(s) 165-165 h
- `11:17:58`   meta-improver: 1 output(s) 157-157 h
- `11:17:58`   fabrication-weekly: 1 output(s) 149-149 h
- `11:17:58`   playbook-engine: 2 output(s) 148-148 h
- `11:17:58`   13f-clone-alpha: 1 output(s) 147-147 h
- `11:17:58`   sec-bulk: 1 output(s) 146-146 h
- `11:17:58`   bis-crossborder: 1 output(s) 145-145 h
- `11:17:58`   seasonality: 1 output(s) 144-144 h
- `11:17:58`   smart-money-13f: 1 output(s) 144-144 h
- `11:17:58`   buyback-scanner: 1 output(s) 143-143 h
- `11:17:58`   index-inclusion: 1 output(s) 142-142 h
- `11:17:58`   whales: 1 output(s) 142-142 h
- `11:17:58`   methodology-scout: 3 output(s) 129-129 h
- `11:17:58`   fundamental-census: 4 output(s) 125-125 h
- `11:17:58`   signal-halflife: 2 output(s) 121-121 h
- `11:17:58`   imf-full: 2 output(s) 120-120 h
- `11:17:58`   nyfed-dealer-survey: 1 output(s) 115-115 h
- `11:17:58`   inventory-drawdown: 1 output(s) 108-108 h
- `11:17:58`   capital-inflows-countries: 1 output(s) 108-108 h
- `11:17:58`   world-data: 3 output(s) 103-103 h
- `11:17:58`   etf-census: 2 output(s) 101-101 h
- `11:17:58`   fi-census: 2 output(s) 100-100 h
- `11:17:58`   equity-ftd: 1 output(s) 68-68 h
- `11:17:58`   forensic-screen: 1 output(s) 66-66 h
- `11:17:58`   crypto-emergence: 1 output(s) 60-60 h
- `11:17:58`   stock-xray: 1 output(s) 59-59 h
- `11:17:58` engines with at least one output < 30 h: 731 of 898 (Sat Dec 19: 801 of 895; Fri Dec 18: 799 of 892)
- `11:17:58` DEAD outputs (>= 7 d), oldest first, 174 total (Dec 19: 163 + early-warning/private-raises crossed Dec 19; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:17:58`   data/feedback-summary.json: 5519 h (229.9 d)
- `11:17:58`   data/user-watchlist.json: 5444 h (226.8 d)
- `11:17:58`   data/user-trades-stats.json: 5444 h (226.8 d)
- `11:17:58`   data/user-trades.json: 5444 h (226.8 d)
- `11:17:58`   data/carry-surface/alert-history.json: 4771 h (198.8 d)
- `11:17:58`   data/_alerts/convergence-radar-alerted.json: 4598 h (191.6 d)
- `11:17:58`   data/quiver-congress-cache.json: 4269 h (177.9 d)
- `11:17:58`   data/_cache/chokepoint-irreplaceability.json: 4100 h (170.8 d)
- `11:17:58`   data/ka-config.json: 3815 h (159.0 d)
- `11:17:58`   data/khalid-config.json: 3815 h (159.0 d)
- `11:17:58`   data/_state/fleet-integrity-baseline.json: 3381 h (140.9 d)
- `11:17:58`   data/ecb-confidence.json: 3352 h (139.7 d)
- `11:17:58`   data/audit/inventory.json: 3302 h (137.6 d)
- `11:17:58`   data/calibration-snapshot.json: 3302 h (137.6 d)
- `11:17:58`   data/asymmetric-scorer.json: 3302 h (137.6 d)
- `11:17:58`   data/a2a/decisions.json: 3301 h (137.5 d)
- `11:17:58`   data/a2a/patches.json: 3296 h (137.3 d)
- `11:17:58`   data/a2a/cli-sessions.json: 3280 h (136.7 d)
- `11:17:58`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3274 h (136.4 d)
- `11:17:58`   data/macro-frontrun-sniffer-history.json: 3274 h (136.4 d)
- `11:17:58`   data/_state/d1-classification-cache.json: 3270 h (136.3 d)
- `11:17:58`   data/_state/d1-scan-cursor.json: 3270 h (136.3 d)
- `11:17:58`   data/audit/approvals.json: 3268 h (136.2 d)
- `11:17:58`   data/_alerts/frontrun-sniffer-alert-state.json: 3262 h (135.9 d)
- `11:17:58`   data/frontrun-sniffer-history.json: 3262 h (135.9 d)
- `11:17:58`   data/auction-crisis-alert-state.json: 3261 h (135.9 d)
- `11:17:58`   data/divergence-interpreted-state.json: 3259 h (135.8 d)
- `11:17:58`   data/a2a/threads/0805201645.json: 3256 h (135.7 d)
- `11:17:58`   data/a2a/registry.json: 3237 h (134.9 d)
- `11:17:58`   data/a2a/tasks.json: 3237 h (134.9 d)
- `11:17:58`   data/a2a/stalled.json: 3235 h (134.8 d)
- `11:17:58`   data/_state/fred-categories.json: 3179 h (132.5 d)
- `11:17:58`   data/warm/oecd/flow-triplets.json.gz: 3152 h (131.3 d)
- `11:17:58`   data/warm/portwatch/layer-choice.json: 3133 h (130.5 d)
- `11:17:58`   data/warm/archived-fred/_index.json: 3056 h (127.3 d)
- `11:17:58`   data/tv-bars-status.json: 3047 h (127.0 d)
- `11:17:58`   data/warm/tv-bars/_index.json: 3047 h (127.0 d)
- `11:17:58`   data/warm/tv-bars/_state.json: 3047 h (127.0 d)
- `11:17:58`   data/warm/nyfed-research/_manifest.json: 3018 h (125.7 d)
- `11:17:58`   data/providers/tape/cvd-daily.json: 2984 h (124.4 d)
- `11:17:58`   data/providers/finra/shortvol.json: 2984 h (124.4 d)
- `11:17:58`   data/tape-truth.json: 2984 h (124.4 d)
- `11:17:58`   data/industry-case.json: 2983 h (124.3 d)
- `11:17:58`   data/floor-audit/config.json: 2937 h (122.4 d)
- `11:17:58`   data/warm/worldbank-full/catalog.json.gz: 2842 h (118.4 d)
- `11:17:58`   data/tv-watchlists.json: 2824 h (117.7 d)
- `11:17:58`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2815 h (117.3 d)
- `11:17:58`   data/tv-sources.json: 2807 h (117.0 d)
- `11:17:58`   data/macro-frontrun-sniffer.json: 2458 h (102.4 d)
- `11:17:58`   data/frontrun-sniffer.json: 2458 h (102.4 d)
- `11:17:58`   data/portfolio-manager-brief.json: 2452 h (102.2 d)
- `11:17:58`   data/wealth-plan-snapshot.json: 2446 h (101.9 d)
- `11:17:58`   data/alert-history.json: 2443 h (101.8 d)
- `11:17:58`   data/fomc-calibration.json: 2318 h (96.6 d)
- `11:17:58`   data/history/lev-etf-tilt.json: 2251 h (93.8 d)
- `11:17:58`   data/config/nyfed-pd-spec.json: 2249 h (93.7 d)
- `11:17:58`   data/providers/h41/WLRRAFOIAL.json: 2234 h (93.1 d)
- `11:17:58`   data/composite-snapshots.json: 2232 h (93.0 d)
- `11:17:58`   data/ath.json: 2227 h (92.8 d)
- `11:17:58`   data/auction-tenor-signals.json: 2223 h (92.6 d)
- `11:17:58` outputs that crossed the 7-day line since the Dec 19 run (7-8 d old): 11
- `11:17:58`   data/interpretations/yield-curve.json: 7.8 d
- `11:17:58`   data/interpretations/vix-curve.json: 7.8 d
- `11:17:58`   data/interpretations/credit-spreads.json: 7.8 d
- `11:17:58`   data/interpretations/dollar.json: 7.8 d
- `11:17:58`   data/interpretations/eurodollar.json: 7.8 d
- `11:17:58`   data/interpretations/systemic-stress.json: 7.8 d
- `11:17:58`   data/interpretations/real-rates.json: 7.8 d
- `11:17:58`   data/warm/early-warning/oil-flows.json.gz: 7.3 d
- `11:17:58`   data/sec-midas-agg.json: 7.3 d
- `11:17:58`   data/sec-midas-agg/series.json.gz: 7.3 d
- `11:17:58`   data/library/_reviewed.json.gz: 7.3 d
- `11:17:58` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:17:59` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-20T02:29:58.339884+00:00 | 1 finding(s)
- `11:17:59`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 4103, "inflight": 0, "total": 4103}}
- `11:17:59` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:17:59` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:17:59` alarms_in_alarm: none
- `11:17:59` anomaly_held: 0
- `11:17:59` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:17:59` baseline_usd_day: 11.59
- `11:17:59` budget_actual: 184.236
- `11:17:59` budget_forecast: 320.871
- `11:17:59` cap: 600.0
- `11:17:59` capped: 6
- `11:17:59` engines_fresh: 731
- `11:17:59` engines_missed_two_slots: 32
- `11:17:59` event_kinds: {}
- `11:17:59` events_since_11500: 0
- `11:17:59` held_total: 6
- `11:17:59` meter_top: symdir $28.76; polygon-bank $4.41; eia-bank $2.99; finra-full $1.79; outcome-checker $1.16; data-census $1.06
- `11:17:59` mode: enforce
- `11:17:59` monitor_findings: 1
- `11:17:59` mtd: 184.24
- `11:17:59` newly_dead: 11
- `11:17:59` out_dead: 174
- `11:17:59` out_fresh: 1287
- `11:17:59` out_missing: 24
- `11:17:59` out_stale: 242
- `11:17:59` outputs: 1727
- `11:17:59` projected_eom: 329.4
- `11:17:59` relay_marker_age_h: 99.1
- `11:17:59` s3_usd_recent: 2026-12-14 7.01; 2026-12-15 6.94; 2026-12-16 9.03; 2026-12-17 8.17; 2026-12-18 6.37
- `11:17:59` stage: NORMAL
- `11:17:59` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:17:59` storage_day: 2026-12-19
- `11:17:59` storage_last_gb: 1485.966
- `11:17:59` storage_last_level: None
- `11:17:59` storage_live_partial_days: none
- `11:17:59` version: 1.6.1
- `11:17:59` versioning: None
- `11:17:59` ✅ daily health status read; nothing changed (stage NORMAL, MTD $184.236, forecast $320.871, CAP 6, ANOM 0, fresh outputs 1287 of 1727)

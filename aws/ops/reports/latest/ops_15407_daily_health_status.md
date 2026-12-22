# ops 15407 - daily health status 2026-12-22 (governor status + caps + events since ops 13206, output freshness, fleet-error-monitor, FMP hold; Tuesday, day 22 of December, after a build night; read-only)

**Status:** success  
**Duration:** 9.0s  
**Finished:** 2026-12-22T11:18:30+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | dead_retired | engines_fresh | engines_missed_two_slots | event_kinds | events_since_13206 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 11.59 | 209.361 | 306.623 | 600.0 | 6 | 17 | 815 | 21 | {} | 0 | 6 | symdir $35.56; polygon-bank $4.84; eia-bank $3.31; finra-full $2.15; outcome-checker $1.19; data-census $1.07 | enforce | 2 | 209.36 | 4 | 183 | 1473 | 24 | 83 | 1763 | 331.36 | 147.2 | 2026-12-16 9.03; 2026-12-17 8.17; 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-21 | 1499.538 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:18:23` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:23` cap $600.0 (budget) | budget limit $600.0 actual $209.361 forecast $306.623
- `11:18:23` thresholds: {"baseline_usd_day": 11.59, "brake_at": 533.14, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 9.53, "freeze_at": 573.14, "freeze_line_floored": false, "frozen_eom": 226.22, "lag_buffer": 11.59, "mtd": 209.36, "projected_eom": 331.36, "reserve": 26.86, "residual_usd_day": 0.55, "sources": {"budget_actual": 209.361, "ce_mtd": 204.2879}}
- `11:18:23` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:18:23` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:18:23` anomaly held (ANOM): none
- `11:18:23` fuse: {"checked_at": "2026-12-22T11:07:37.861717+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.73, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-polygon-bank", 0.92], ["justhodl-eia-bank", 0.61], ["justhodl-symdir", 0.43], ["justhodl-snb", 0.39], ["justhodl-signal-scorecard", 0.17], ["justhodl-cycle-features", 0.07], ["justhodl-crisis-scorecard", 0.05], ["justhodl-sdmx-walker", 0.03]]}
- `11:18:23` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 24 functions ran, fleet $2.73/day; month-to-date top: justhodl-symdir $35.56, justhodl-polygon-bank $4.84, justhodl-eia-bank $3.31"], "mode": "enforce", "mtd": 209.36, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 11.59, "brake_at": 533.14, "budget_forecast": 306.623, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 9.54, "freeze_at": 573.14, "freeze_line_floored": false, "frozen_eom": 226.22, "lag_buffer": 11.59, "mtd": 209.36, "projected_eom": 331.45, "reserve": 26.86, "residual_source": "min7", "residual_usd_day": 0.55, "sources": {"budge
- `11:18:23` cadence sentinel: {"checked": 970, "checked_at": "2026-12-22T00:07:37.839259+00:00", "day": "2026-12-22", "errors": [], "violators": []} | fixed entries: 0
- `11:18:23` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:18:23` meter: {"active": 24, "daily": {"2026-12-08": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.0001], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 2.8e-05], "benzinga-news-agent": [7.0, 8.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [6.0, 0.0003], "bond-indices-agent": [7.0, 0.000752], "census-economic-agent": [6.0, 0.000213], "cftc-futures-positioning-agent": [9.0, 0.000208], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.3e-05], "daily-liquidity-report": [1.0, 0.000105], "dollar-strength-agent": [7.0, 0.000806], "eia-energy-agent": [1.0, 6.1e-05], "enhanced-repo-agent": [8.0, 7.3e-05], "fedliquidityapi": [11.
- `11:18:23` storage: day 2026-12-21 | versioning None | warn_days None | trip_days None
- `11:18:23` storage last assessment: {"day": "2026-12-20", "delta_gb": 8.11, "delta_objects": 121203, "delta_pct": 0.54, "gb": 1499.538, "level": null, "objects": 13256878, "prev": "2026-12-19", "prev_gb": 1491.43, "reason": "growth +8.1 GB (+0.5%), +121203 objects over 2026-12-20"}
- `11:18:23` S3 line, last 10 days: 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94, 2026-12-16 $9.03, 2026-12-17 $8.17, 2026-12-18 $6.37, 2026-12-19 $5.93, 2026-12-20 $5.09  (at the Dec 21 run: Dec 17 $8.17, Dec 18 $6.37, Dec 19 $5.93)
- `11:18:23` ⚠ S3 line $6.94 on 2026-12-15 - above the $6 line (Dec 19 $5.93 at the Dec 21 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:18:23` ⚠ S3 line $9.03 on 2026-12-16 - above the $6 line (Dec 19 $5.93 at the Dec 21 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:18:23` ⚠ S3 line $8.17 on 2026-12-17 - above the $6 line (Dec 19 $5.93 at the Dec 21 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:18:23` ⚠ S3 line $6.37 on 2026-12-18 - above the $6 line (Dec 19 $5.93 at the Dec 21 run); the build week's bank fills; lifecycle / archive are Khalid's call
- `11:18:23` service spend 2026-12-16: total $15.41 | Amazon Simple Storage Service $9.03, AWS Lambda $5.33, AmazonCloudWatch $0.44, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:18:23` service spend 2026-12-17: total $13.77 | Amazon Simple Storage Service $8.17, AWS Lambda $4.69, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:23` service spend 2026-12-18: total $14.88 | AWS Lambda $7.56, Amazon Simple Storage Service $6.37, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:23` service spend 2026-12-19: total $11.82 | Amazon Simple Storage Service $5.93, AWS Lambda $4.94, AmazonCloudWatch $0.45, Amazon DynamoDB $0.14, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:23` service spend 2026-12-20: total $11.29 | AWS Lambda $5.27, Amazon Simple Storage Service $5.09, AmazonCloudWatch $0.45, Amazon DynamoDB $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:18:23` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:23` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:23` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:23` storage_selftest live days: {"2026-12-16": {"gb": 1482.976, "objects": 12737583}, "2026-12-17": {"gb": 1479.558, "objects": 12886753}, "2026-12-18": {"gb": 1485.966, "objects": 13012725}, "2026-12-19": {"gb": 1491.43, "objects": 13135675}, "2026-12-20": {"gb": 1499.538, "objects": 13256878}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:24` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:24` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:18:24` month-to-date top 25: symdir $35.56, polygon-bank $4.84, eia-bank $3.31, finra-full $2.15, outcome-checker $1.19, data-census $1.07, fmp-walker $0.98, signal-genealogy $0.96, bank-histories $0.63, thesis-engine $0.57, katlin $0.57, tradingview $0.56, fmp-bank $0.51, flow-lookthrough $0.51, feed-catalog $0.50, ecb-deep $0.50, wl-engines $0.50, institutions $0.49, bank-factors $0.48, tv-bars $0.46
- `11:18:24` ⚠ engines past half the $50 cap this month: [('justhodl-symdir', 35.556)]
## C. governor event records since ops 13206 (2026-12-21 11:13 UTC), the relay marker, alarm states

- `11:18:24` event records since the Dec 21 run: 0 | kinds {} | newest -
- `11:18:24` relay marker 147.2 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:18:24` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:18:24` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:18:24` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:18:24` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:18:24` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:18:24` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:18:24` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:18:24` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:18:24` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:24` manifest 2026-12-22T07:09:09.484925+00:00 (engine-manifest.v3): 906 engines with data/ keys of 1045 listed, 1763 declared data/ keys
- `11:18:29` outputs by tier: {'FRESH': 1473, 'DEAD': 183, 'STALE': 83, 'MISSING': 24} (Mon Dec 21, ops 13206: fresh 1282, stale 238, dead 184, missing 24 of 1,728 with 898 engines; Sun Dec 20: 1287 / 242 / 174 / 24; last Tuesday Dec 15: 1285 / 89 / 169 / 24 of 1,620)
- `11:18:29` SILENT engines - ALL outputs 54 h - 7 d old (Mon Dec 21: 98, the Monday-after-a-weekend reading; Tue Dec 15: 13): 21
- `11:18:29`   nyfed-dealer-survey: 1 output(s) 163-163 h
- `11:18:29`   inventory-drawdown: 1 output(s) 156-156 h
- `11:18:29`   capital-inflows-countries: 1 output(s) 156-156 h
- `11:18:29`   etf-census: 2 output(s) 149-149 h
- `11:18:29`   fi-census: 2 output(s) 148-148 h
- `11:18:29`   equity-ftd: 1 output(s) 116-116 h
- `11:18:29`   crypto-emergence: 1 output(s) 108-108 h
- `11:18:29`   naaim: 1 output(s) 90-90 h
- `11:18:29`   liquidity-profile: 1 output(s) 85-85 h
- `11:18:29`   treasury-noise: 2 output(s) 70-70 h
- `11:18:29`   asset-discovery: 1 output(s) 70-70 h
- `11:18:29`   brain-compiler: 1 output(s) 70-70 h
- `11:18:29`   base-rates: 1 output(s) 69-69 h
- `11:18:29`   spx-beaters: 1 output(s) 69-69 h
- `11:18:29`   beaters-grader: 1 output(s) 68-68 h
- `11:18:29`   ici-flows: 1 output(s) 64-64 h
- `11:18:29`   wl-engines: 3 output(s) 60-61 h
- `11:18:29`   thesis-engine: 2 output(s) 60-60 h
- `11:18:29`   institutions: 4 output(s) 60-60 h
- `11:18:29`   forward-returns: 1 output(s) 56-56 h
- `11:18:29`   symbol-dictionary: 1 output(s) 54-54 h
- `11:18:29` engines with at least one output < 30 h: 815 of 906 (Mon Dec 21: 730 of 898; Sun Dec 20: 731 of 898)
- `11:18:29` DEAD outputs (>= 7 d), oldest first, 183 total (Dec 21: 184, incl. fast-filings (retired Dec 14), 13f-security-master, korea-trade releases, ishares-product-map, china-money panel + four early-warning series crossed Dec 21 (all write-on-change, owners running - ops 13207); the seven market-interpreter data/interpretations/* (Anthropic 401 since Dec 13, Khalid's key decision), sec-midas-agg, library/_reviewed, early-warning/oil-flows crossed Dec 20; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:18:29` of these, 17 belong only to retired engines (config/retired-engines.json) and are expected to stay dead
- `11:18:29`   data/feedback-summary.json: 5567 h (231.9 d)
- `11:18:29`   data/user-watchlist.json: 5492 h (228.8 d)
- `11:18:29`   data/user-trades-stats.json: 5492 h (228.8 d)
- `11:18:29`   data/user-trades.json: 5492 h (228.8 d)
- `11:18:29`   data/carry-surface/alert-history.json: 4819 h (200.8 d)
- `11:18:29`   data/_alerts/convergence-radar-alerted.json: 4646 h (193.6 d)
- `11:18:29`   data/quiver-congress-cache.json: 4317 h (179.9 d)
- `11:18:29`   data/_cache/chokepoint-irreplaceability.json: 4148 h (172.8 d)
- `11:18:29`   data/ka-config.json: 3863 h (161.0 d)
- `11:18:29`   data/khalid-config.json: 3863 h (161.0 d)
- `11:18:29`   data/_state/fleet-integrity-baseline.json: 3429 h (142.9 d)
- `11:18:29`   data/ecb-confidence.json: 3400 h (141.7 d)
- `11:18:29`   data/audit/inventory.json: 3350 h (139.6 d)
- `11:18:29`   data/calibration-snapshot.json: 3350 h (139.6 d)
- `11:18:29`   data/asymmetric-scorer.json: 3350 h (139.6 d)
- `11:18:29`   data/a2a/decisions.json: 3349 h (139.5 d)
- `11:18:29`   data/a2a/patches.json: 3344 h (139.3 d)
- `11:18:29`   data/a2a/cli-sessions.json: 3328 h (138.7 d)
- `11:18:29`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3322 h (138.4 d)
- `11:18:29`   data/macro-frontrun-sniffer-history.json: 3322 h (138.4 d)
- `11:18:29`   data/_state/d1-classification-cache.json: 3318 h (138.3 d)
- `11:18:29`   data/_state/d1-scan-cursor.json: 3318 h (138.3 d)
- `11:18:29`   data/audit/approvals.json: 3316 h (138.2 d)
- `11:18:29`   data/_alerts/frontrun-sniffer-alert-state.json: 3310 h (137.9 d)
- `11:18:29`   data/frontrun-sniffer-history.json: 3310 h (137.9 d)
- `11:18:29`   data/auction-crisis-alert-state.json: 3309 h (137.9 d)
- `11:18:29`   data/divergence-interpreted-state.json: 3307 h (137.8 d)
- `11:18:29`   data/a2a/threads/0805201645.json: 3304 h (137.7 d)
- `11:18:29`   data/a2a/registry.json: 3285 h (136.9 d)
- `11:18:29`   data/a2a/tasks.json: 3285 h (136.9 d)
- `11:18:29`   data/a2a/stalled.json: 3283 h (136.8 d)
- `11:18:29`   data/_state/fred-categories.json: 3227 h (134.5 d)
- `11:18:29`   data/warm/oecd/flow-triplets.json.gz: 3200 h (133.3 d)
- `11:18:29`   data/warm/portwatch/layer-choice.json: 3181 h (132.5 d)
- `11:18:29`   data/warm/archived-fred/_index.json: 3104 h (129.3 d)
- `11:18:29`   data/tv-bars-status.json: 3095 h (129.0 d)
- `11:18:29`   data/warm/tv-bars/_index.json: 3095 h (129.0 d)
- `11:18:29`   data/warm/tv-bars/_state.json: 3095 h (129.0 d)
- `11:18:29`   data/warm/nyfed-research/_manifest.json: 3066 h (127.7 d)
- `11:18:29`   data/providers/tape/cvd-daily.json: 3032 h (126.4 d)
- `11:18:29`   data/providers/finra/shortvol.json: 3032 h (126.4 d)
- `11:18:29`   data/tape-truth.json: 3032 h (126.4 d)
- `11:18:29`   data/industry-case.json: 3031 h (126.3 d)
- `11:18:29`   data/floor-audit/config.json: 2985 h (124.4 d)
- `11:18:29`   data/warm/worldbank-full/catalog.json.gz: 2890 h (120.4 d)
- `11:18:29`   data/tv-watchlists.json: 2872 h (119.7 d)
- `11:18:29`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2863 h (119.3 d)
- `11:18:29`   data/tv-sources.json: 2855 h (119.0 d)
- `11:18:29`   data/macro-frontrun-sniffer.json: 2506 h (104.4 d)
- `11:18:29`   data/frontrun-sniffer.json: 2506 h (104.4 d)
- `11:18:29`   data/portfolio-manager-brief.json: 2500 h (104.2 d)
- `11:18:29`   data/wealth-plan-snapshot.json: 2494 h (103.9 d)
- `11:18:29`   data/alert-history.json: 2491 h (103.8 d)
- `11:18:29`   data/fomc-calibration.json: 2366 h (98.6 d)
- `11:18:29`   data/history/lev-etf-tilt.json: 2299 h (95.8 d)
- `11:18:29`   data/config/nyfed-pd-spec.json: 2297 h (95.7 d)
- `11:18:29`   data/providers/h41/WLRRAFOIAL.json: 2282 h (95.1 d)
- `11:18:29`   data/composite-snapshots.json: 2280 h (95.0 d)
- `11:18:29`   data/ath.json: 2275 h (94.8 d)
- `11:18:29`   data/auction-tenor-signals.json: 2271 h (94.6 d)
- `11:18:29` outputs that crossed the 7-day line since the Dec 21 run (7-8 d old): 4
- `11:18:29`   data/_state/fundamental-census-cursor.json: 7.2 d
- `11:18:29`   data/fundamental-census-history.json: 7.2 d
- `11:18:29`   data/fundamental-census-matrix.json: 7.2 d
- `11:18:29`   data/fundamental-census.json: 7.2 d
- `11:18:29` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:18:29` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-22T02:29:59.620383+00:00 | 2 finding(s)
- `11:18:29`   {"lambda": "cftc-futures-positioning-agent", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 5, "errors": 0, "throttles": 7, "error_rate_pct": 0.0}
- `11:18:29`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 4433, "inflight": 0, "total": 4433}}
- `11:18:30` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:18:30` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:18:30` alarms_in_alarm: none
- `11:18:30` anomaly_held: 0
- `11:18:30` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:18:30` baseline_usd_day: 11.59
- `11:18:30` budget_actual: 209.361
- `11:18:30` budget_forecast: 306.623
- `11:18:30` cap: 600.0
- `11:18:30` capped: 6
- `11:18:30` dead_retired: 17
- `11:18:30` engines_fresh: 815
- `11:18:30` engines_missed_two_slots: 21
- `11:18:30` event_kinds: {}
- `11:18:30` events_since_13206: 0
- `11:18:30` held_total: 6
- `11:18:30` meter_top: symdir $35.56; polygon-bank $4.84; eia-bank $3.31; finra-full $2.15; outcome-checker $1.19; data-census $1.07
- `11:18:30` mode: enforce
- `11:18:30` monitor_findings: 2
- `11:18:30` mtd: 209.36
- `11:18:30` newly_dead: 4
- `11:18:30` out_dead: 183
- `11:18:30` out_fresh: 1473
- `11:18:30` out_missing: 24
- `11:18:30` out_stale: 83
- `11:18:30` outputs: 1763
- `11:18:30` projected_eom: 331.36
- `11:18:30` relay_marker_age_h: 147.2
- `11:18:30` s3_usd_recent: 2026-12-16 9.03; 2026-12-17 8.17; 2026-12-18 6.37; 2026-12-19 5.93; 2026-12-20 5.09
- `11:18:30` stage: NORMAL
- `11:18:30` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:18:30` storage_day: 2026-12-21
- `11:18:30` storage_last_gb: 1499.538
- `11:18:30` storage_last_level: None
- `11:18:30` storage_live_partial_days: none
- `11:18:30` version: 1.6.1
- `11:18:30` versioning: None
- `11:18:30` ✅ daily health status read; nothing changed (stage NORMAL, MTD $209.361, forecast $306.623, CAP 6, ANOM 0, fresh outputs 1473 of 1763)

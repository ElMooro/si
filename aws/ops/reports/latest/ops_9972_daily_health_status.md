# ops 9972 - daily health status 2026-12-17 (governor status + caps + events since ops 8362, output freshness, fleet-error-monitor, FMP hold; Thursday, day 17 of December, during a live build session; read-only)

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-12-17T11:19:07+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_8362 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 7.77 | 144.458 | 311.791 | 600.0 | 6 | 800 | 36 | {} | 0 | 6 | symdir $18.47; polygon-bank $3.64; eia-bank $2.49; outcome-checker $1.14; finra-full $1.05; data-census $1.03 | enforce | 2 | 144.46 | 2 | 161 | 1397 | 24 | 102 | 1684 | 265.15 | 27.2 | 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-16 | 1486.81 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:19:02` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:19:02` cap $600.0 (budget) | budget limit $600.0 actual $144.458 forecast $311.791
- `11:19:02` thresholds: {"baseline_usd_day": 7.77, "brake_at": 513.66, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 14.53, "freeze_at": 553.66, "freeze_line_floored": false, "frozen_eom": 180.8, "lag_buffer": 7.77, "mtd": 144.46, "projected_eom": 265.15, "reserve": 46.34, "residual_usd_day": 1.97, "sources": {"budget_actual": 144.458, "ce_mtd": 144.4585}}
- `11:19:02` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:19:02` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:19:02` anomaly held (ANOM): none
- `11:19:02` fuse: {"checked_at": "2026-12-17T10:07:37.707381+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 5.23, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.55], ["justhodl-polygon-bank", 0.92], ["justhodl-eia-bank", 0.62], ["justhodl-crowding-board", 0.45], ["justhodl-opportunity-finder", 0.41], ["justhodl-regime-board", 0.31], ["justhodl-etf-universe", 0.23], ["justhodl-risk-reward", 0.21]]}
- `11:19:02` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 29 functions ran, fleet $3.16/day; month-to-date top: justhodl-symdir $18.47, justhodl-polygon-bank $3.64, justhodl-eia-bank $2.49"], "mode": "enforce", "mtd": 144.46, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.77, "brake_at": 513.64, "budget_forecast": 311.791, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 14.54, "freeze_at": 553.64, "freeze_line_floored": false, "frozen_eom": 180.82, "lag_buffer": 7.77, "mtd": 144.46, "projected_eom": 265.21, "reserve": 46.36, "residual_source": "min7", "residual_usd_day": 1.97, "sources": {"budget
- `11:19:02` cadence sentinel: {"checked": 936, "checked_at": "2026-12-17T00:07:37.874455+00:00", "day": "2026-12-17", "errors": [], "violators": []} | fixed entries: 0
- `11:19:02` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:19:02` meter: {"active": 29, "daily": {"2026-12-03": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [12.0, 0.000126], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [9.0, 2.8e-05], "benzinga-news-agent": [4.0, 5e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [7.0, 0.000334], "bond-indices-agent": [8.0, 0.000674], "census-economic-agent": [7.0, 0.000235], "cftc-futures-positioning-agent": [9.0, 0.000137], "chatgpt-agent-api": [6.0, 0.0], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 8.2e-05], "dollar-strength-agent": [8.0, 0.000735], "eia-energy-agent": [1.0, 6.8e-05], "enhanced-repo-agent": [9.0, 0.000102], "fedliquidityapi": [1
- `11:19:02` storage: day 2026-12-16 | versioning None | warn_days None | trip_days None
- `11:19:02` storage last assessment: {"day": "2026-12-15", "delta_gb": 35.69, "delta_objects": 214885, "delta_pct": 2.46, "gb": 1486.81, "level": null, "objects": 12592539, "prev": "2026-12-14", "prev_gb": 1451.122, "reason": "growth +35.7 GB (+2.5%), +214885 objects over 2026-12-15"}
- `11:19:02` S3 line, last 10 days: 2026-12-06 $3.43, 2026-12-07 $3.73, 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94  (Dec 10-14 at the Dec 16 run: $5.05 / $6.25 / $6.86 / $6.32 / $7.01)
- `11:19:02` ⚠ S3 line $6.94 on 2026-12-15 - above the $6 line; the session week's bank fills; Khalid's call
- `11:19:02` service spend 2026-12-11: total $9.90 | Amazon Simple Storage Service $6.25, AWS Lambda $2.33, Amazon DynamoDB $0.55, AmazonCloudWatch $0.38, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:19:02` service spend 2026-12-12: total $12.57 | Amazon Simple Storage Service $6.86, AWS Lambda $4.67, AmazonCloudWatch $0.39, Amazon DynamoDB $0.16, AWS Key Management Service $0.15, AWS Secrets Manager $0.12
- `11:19:02` service spend 2026-12-13: total $12.43 | Amazon Simple Storage Service $6.32, AWS Lambda $5.00, AmazonCloudWatch $0.46, Amazon DynamoDB $0.17, AWS Key Management Service $0.13, AWS Secrets Manager $0.12
- `11:19:02` service spend 2026-12-14: total $11.36 | Amazon Simple Storage Service $7.01, AWS Lambda $3.44, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon DynamoDB $0.11, Amazon EC2 Container Registry  $0.09
- `11:19:02` service spend 2026-12-15: total $13.91 | Amazon Simple Storage Service $6.94, AWS Lambda $5.89, AmazonCloudWatch $0.44, Amazon DynamoDB $0.17, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:19:02` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:19:02` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:19:02` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:19:02` storage_selftest live days: {"2026-12-11": {"gb": 1427.791, "objects": 12095368}, "2026-12-12": {"gb": 1449.84, "objects": 12199632}, "2026-12-13": {"gb": 1457.409, "objects": 12238207}, "2026-12-14": {"gb": 1451.122, "objects": 12377654}, "2026-12-15": {"gb": 1486.81, "objects": 12592539}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:19:03` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:19:03` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:19:03` month-to-date top 25: symdir $18.47, polygon-bank $3.64, eia-bank $2.49, outcome-checker $1.14, finra-full $1.05, data-census $1.03, signal-genealogy $0.84, fmp-walker $0.74, feed-catalog $0.50, bank-histories $0.48, tv-bars $0.46, thesis-engine $0.46, katlin $0.43, institutions $0.41, tradingview $0.40, wl-engines $0.40, fmp-bank $0.39, bank-factors $0.38, flow-lookthrough $0.37, ecb-deep $0.35
## C. governor event records since ops 8362 (2026-12-16 11:13 UTC), the relay marker, alarm states

- `11:19:03` event records since the Dec 16 run: 0 | kinds {} | newest -
- `11:19:03` relay marker 27.2 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:19:03` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:19:03` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:19:03` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:19:03` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:19:03` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:19:03` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:19:03` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:19:03` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:19:03` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:19:03` manifest 2026-12-17T09:48:23.215827+00:00 (engine-manifest.v3): 890 engines with data/ keys of 1029 listed, 1684 declared data/ keys
- `11:19:07` outputs by tier: {'FRESH': 1397, 'STALE': 102, 'DEAD': 161, 'MISSING': 24} (Wed Dec 16, ops 8362: fresh 1341, stale 94, dead 161, missing 24 of 1,620 with 870 engines; Tue Dec 15: 1285 / 89 / 169 / 24)
- `11:19:07` SILENT engines - ALL outputs 54 h - 7 d old (Wed Dec 16: 28, the Sunday weekly set at 69-77 h; Tue Dec 15: 13): 36
- `11:19:07`   polygon-options-flow: 2 output(s) 160-160 h
- `11:19:07`   naaim: 1 output(s) 138-138 h
- `11:19:07`   liquidity-profile: 1 output(s) 133-133 h
- `11:19:07`   base-rates: 1 output(s) 117-117 h
- `11:19:07`   spx-beaters: 1 output(s) 117-117 h
- `11:19:07`   beaters-grader: 1 output(s) 116-116 h
- `11:19:07`   forward-returns: 1 output(s) 104-104 h
- `11:19:07`   symbol-dictionary: 1 output(s) 102-102 h
- `11:19:07`   xbrl-fundamentals: 2 output(s) 101-101 h
- `11:19:07`   spx-history: 1 output(s) 99-99 h
- `11:19:07`   alpha-calibrator: 2 output(s) 98-98 h
- `11:19:07`   gsi-calibrator: 1 output(s) 98-98 h
- `11:19:07`   jsi-calibrator: 1 output(s) 98-98 h
- `11:19:07`   gsi-horizons: 1 output(s) 98-98 h
- `11:19:07`   edge-discovery: 2 output(s) 96-96 h
- `11:19:07`   fast-filings: 1 output(s) 95-95 h
- `11:19:07`   bagger-engine: 1 output(s) 95-95 h
- `11:19:07`   strategy-portfolio: 1 output(s) 95-95 h
- `11:19:07`   hiring-velocity: 1 output(s) 95-95 h
- `11:19:07`   provider-window-sentinel: 1 output(s) 93-93 h
- `11:19:07`   ma-target-predictor: 1 output(s) 93-93 h
- `11:19:07`   weekly-ai-review: 1 output(s) 93-93 h
- `11:19:07`   meta-improver: 1 output(s) 85-85 h
- `11:19:07`   fabrication-weekly: 1 output(s) 77-77 h
- `11:19:07`   playbook-engine: 2 output(s) 76-76 h
- `11:19:07`   13f-clone-alpha: 1 output(s) 75-75 h
- `11:19:07`   sec-bulk: 1 output(s) 74-74 h
- `11:19:07`   bis-crossborder: 1 output(s) 73-73 h
- `11:19:07`   seasonality: 1 output(s) 72-72 h
- `11:19:07`   smart-money-13f: 1 output(s) 72-72 h
- `11:19:07`   buyback-scanner: 1 output(s) 71-71 h
- `11:19:07`   index-inclusion: 1 output(s) 70-70 h
- `11:19:07`   whales: 1 output(s) 70-70 h
- `11:19:07`   signal-orthogonality: 1 output(s) 63-63 h
- `11:19:07`   crypto-emergence: 1 output(s) 60-60 h
- `11:19:07`   methodology-scout: 3 output(s) 57-57 h
- `11:19:07` engines with at least one output < 30 h: 800 of 890 (Wed Dec 16: 778 of 870; Tue Dec 15: 761 of 850)
- `11:19:07` DEAD outputs (>= 7 d), oldest first, 161 total (Dec 16: 161; known: cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:19:07`   data/feedback-summary.json: 5447 h (226.9 d)
- `11:19:07`   data/user-watchlist.json: 5372 h (223.8 d)
- `11:19:07`   data/user-trades-stats.json: 5372 h (223.8 d)
- `11:19:07`   data/user-trades.json: 5372 h (223.8 d)
- `11:19:07`   data/carry-surface/alert-history.json: 4699 h (195.8 d)
- `11:19:07`   data/_alerts/convergence-radar-alerted.json: 4526 h (188.6 d)
- `11:19:07`   data/quiver-congress-cache.json: 4197 h (174.9 d)
- `11:19:07`   data/_cache/chokepoint-irreplaceability.json: 4028 h (167.8 d)
- `11:19:07`   data/ka-config.json: 3743 h (156.0 d)
- `11:19:07`   data/khalid-config.json: 3743 h (156.0 d)
- `11:19:07`   data/_state/fleet-integrity-baseline.json: 3309 h (137.9 d)
- `11:19:07`   data/ecb-confidence.json: 3280 h (136.7 d)
- `11:19:07`   data/audit/inventory.json: 3230 h (134.6 d)
- `11:19:07`   data/calibration-snapshot.json: 3230 h (134.6 d)
- `11:19:07`   data/asymmetric-scorer.json: 3230 h (134.6 d)
- `11:19:07`   data/a2a/decisions.json: 3229 h (134.5 d)
- `11:19:07`   data/a2a/patches.json: 3224 h (134.3 d)
- `11:19:07`   data/a2a/cli-sessions.json: 3208 h (133.7 d)
- `11:19:07`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3202 h (133.4 d)
- `11:19:07`   data/macro-frontrun-sniffer-history.json: 3202 h (133.4 d)
- `11:19:07`   data/_state/d1-classification-cache.json: 3198 h (133.3 d)
- `11:19:07`   data/_state/d1-scan-cursor.json: 3198 h (133.3 d)
- `11:19:07`   data/audit/approvals.json: 3196 h (133.2 d)
- `11:19:07`   data/_alerts/frontrun-sniffer-alert-state.json: 3190 h (132.9 d)
- `11:19:07`   data/frontrun-sniffer-history.json: 3190 h (132.9 d)
- `11:19:07`   data/auction-crisis-alert-state.json: 3189 h (132.9 d)
- `11:19:07`   data/divergence-interpreted-state.json: 3187 h (132.8 d)
- `11:19:07`   data/a2a/threads/0805201645.json: 3184 h (132.7 d)
- `11:19:07`   data/a2a/registry.json: 3165 h (131.9 d)
- `11:19:07`   data/a2a/tasks.json: 3165 h (131.9 d)
- `11:19:07`   data/a2a/stalled.json: 3163 h (131.8 d)
- `11:19:07`   data/_state/fred-categories.json: 3107 h (129.5 d)
- `11:19:07`   data/warm/oecd/flow-triplets.json.gz: 3080 h (128.3 d)
- `11:19:07`   data/warm/portwatch/layer-choice.json: 3061 h (127.5 d)
- `11:19:07`   data/warm/archived-fred/_index.json: 2984 h (124.3 d)
- `11:19:07`   data/tv-bars-status.json: 2975 h (124.0 d)
- `11:19:07`   data/warm/tv-bars/_index.json: 2975 h (124.0 d)
- `11:19:07`   data/warm/tv-bars/_state.json: 2975 h (124.0 d)
- `11:19:07`   data/warm/nyfed-research/_manifest.json: 2946 h (122.7 d)
- `11:19:07`   data/providers/tape/cvd-daily.json: 2912 h (121.4 d)
- `11:19:07`   data/providers/finra/shortvol.json: 2912 h (121.4 d)
- `11:19:07`   data/tape-truth.json: 2912 h (121.4 d)
- `11:19:07`   data/industry-case.json: 2911 h (121.3 d)
- `11:19:07`   data/floor-audit/config.json: 2865 h (119.4 d)
- `11:19:07`   data/warm/worldbank-full/catalog.json.gz: 2770 h (115.4 d)
- `11:19:07`   data/tv-watchlists.json: 2752 h (114.7 d)
- `11:19:07`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2743 h (114.3 d)
- `11:19:07`   data/tv-sources.json: 2735 h (114.0 d)
- `11:19:07`   data/macro-frontrun-sniffer.json: 2386 h (99.4 d)
- `11:19:07`   data/frontrun-sniffer.json: 2386 h (99.4 d)
- `11:19:07`   data/portfolio-manager-brief.json: 2380 h (99.2 d)
- `11:19:07`   data/wealth-plan-snapshot.json: 2374 h (98.9 d)
- `11:19:07`   data/alert-history.json: 2371 h (98.8 d)
- `11:19:07`   data/fomc-calibration.json: 2246 h (93.6 d)
- `11:19:07`   data/history/lev-etf-tilt.json: 2179 h (90.8 d)
- `11:19:07`   data/config/nyfed-pd-spec.json: 2177 h (90.7 d)
- `11:19:07`   data/providers/h41/WLRRAFOIAL.json: 2162 h (90.1 d)
- `11:19:07`   data/composite-snapshots.json: 2160 h (90.0 d)
- `11:19:07`   data/ath.json: 2155 h (89.8 d)
- `11:19:07`   data/auction-tenor-signals.json: 2151 h (89.6 d)
- `11:19:07` outputs that crossed the 7-day line since the Dec 16 run (7-8 d old): 2
- `11:19:07`   data/etf-holdings-research.json: 7.5 d
- `11:19:07`   data/warm/massive-standin/tickers-stocks-active/latest.json.gz: 7.3 d
- `11:19:07` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:19:07` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-17T02:29:56.263747+00:00 | 2 finding(s)
- `11:19:07`   {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 2, "error_rate_pct": 0.0}
- `11:19:07`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3258, "inflight": 0, "total": 3258}}
- `11:19:07` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:19:07` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:19:07` alarms_in_alarm: none
- `11:19:07` anomaly_held: 0
- `11:19:07` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:19:07` baseline_usd_day: 7.77
- `11:19:07` budget_actual: 144.458
- `11:19:07` budget_forecast: 311.791
- `11:19:07` cap: 600.0
- `11:19:07` capped: 6
- `11:19:07` engines_fresh: 800
- `11:19:07` engines_missed_two_slots: 36
- `11:19:07` event_kinds: {}
- `11:19:07` events_since_8362: 0
- `11:19:07` held_total: 6
- `11:19:07` meter_top: symdir $18.47; polygon-bank $3.64; eia-bank $2.49; outcome-checker $1.14; finra-full $1.05; data-census $1.03
- `11:19:07` mode: enforce
- `11:19:07` monitor_findings: 2
- `11:19:07` mtd: 144.46
- `11:19:07` newly_dead: 2
- `11:19:07` out_dead: 161
- `11:19:07` out_fresh: 1397
- `11:19:07` out_missing: 24
- `11:19:07` out_stale: 102
- `11:19:07` outputs: 1684
- `11:19:07` projected_eom: 265.15
- `11:19:07` relay_marker_age_h: 27.2
- `11:19:07` s3_usd_recent: 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94
- `11:19:07` stage: NORMAL
- `11:19:07` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:19:07` storage_day: 2026-12-16
- `11:19:07` storage_last_gb: 1486.81
- `11:19:07` storage_last_level: None
- `11:19:07` storage_live_partial_days: none
- `11:19:07` version: 1.6.1
- `11:19:07` versioning: None
- `11:19:07` ✅ daily health status read; nothing changed (stage NORMAL, MTD $144.458, forecast $311.791, CAP 6, ANOM 0, fresh outputs 1397 of 1684)

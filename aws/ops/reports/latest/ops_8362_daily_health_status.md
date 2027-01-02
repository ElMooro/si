# ops 8362 - daily health status 2026-12-16 (governor status + caps + events since ops 7980, output freshness, fleet-error-monitor, FMP hold; Wednesday, day 16 of December, during a live build session; read-only)

**Status:** success  
**Duration:** 4.8s  
**Finished:** 2026-12-16T11:16:47+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_7980 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 7.34 | 123.639 | 281.902 | 600.0 | 6 | 778 | 28 | {"anomaly": 2, "trigger-breach": 1, "release-cap": 2} | 5 | 6 | symdir $16.41; polygon-bank $3.28; eia-bank $2.27; outcome-checker $1.13; data-census $1.03; finra-full $0.85 | enforce | 2 | 123.64 | 0 | 161 | 1341 | 24 | 94 | 1620 | 244.97 | 3.1 | 2026-12-10 5.05; 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-15 | 1451.122 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:16:44` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:16:44` cap $600.0 (budget) | budget limit $600.0 actual $123.639 forecast $281.902
- `11:16:44` thresholds: {"baseline_usd_day": 7.34, "brake_at": 525.69, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 15.53, "freeze_at": 565.69, "freeze_line_floored": false, "frozen_eom": 147.95, "lag_buffer": 7.34, "mtd": 123.64, "projected_eom": 244.97, "reserve": 34.31, "residual_usd_day": 1.09, "sources": {"budget_actual": 123.639, "ce_mtd": 123.6389}}
- `11:16:44` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:16:44` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:16:44` anomaly held (ANOM): none
- `11:16:44` fuse: {"checked_at": "2026-12-16T11:07:37.794150+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.65, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-signal-scorecard", 0.16], ["justhodl-cycle-features", 0.14], ["justhodl-symdir", 0.11], ["justhodl-snb", 0.08], ["justhodl-apac-leadlag", 0.05], ["justhodl-sdmx-walker", 0.02], ["justhodl-fundamental-graphs", 0.02], ["justhodl-earnings-sentiment", 0.01]]}
- `11:16:44` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 24 functions ran, fleet $0.65/day; month-to-date top: justhodl-symdir $16.42, justhodl-polygon-bank $3.28, justhodl-eia-bank $2.27"], "mode": "enforce", "mtd": 123.64, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.34, "brake_at": 525.68, "budget_forecast": 281.902, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 15.54, "freeze_at": 565.68, "freeze_line_floored": false, "frozen_eom": 147.96, "lag_buffer": 7.34, "mtd": 123.64, "projected_eom": 245.01, "reserve": 34.32, "residual_source": "min7", "residual_usd_day": 1.09, "sources": {"budget
- `11:16:44` cadence sentinel: {"checked": 921, "checked_at": "2026-12-16T00:07:37.710321+00:00", "day": "2026-12-16", "errors": [], "violators": []} | fixed entries: 0
- `11:16:44` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:16:44` meter: {"active": 24, "daily": {"2026-12-02": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [8.0, 8.1e-05], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [7.0, 2.9e-05], "benzinga-news-agent": [3.0, 3.6e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [5.0, 0.000254], "bond-indices-agent": [6.0, 0.00064], "census-economic-agent": [5.0, 0.000159], "cftc-futures-positioning-agent": [7.0, 0.000132], "chatgpt-agent-api": [4.0, 0.0], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000102], "dollar-strength-agent": [6.0, 0.000584], "eia-energy-agent": [1.0, 0.000559], "enhanced-repo-agent": [7.0, 6.1e-05], "fedliquidityapi": [8
- `11:16:44` storage: day 2026-12-15 | versioning None | warn_days None | trip_days None
- `11:16:44` storage last assessment: {"day": "2026-12-14", "delta_gb": -6.29, "delta_objects": 139447, "delta_pct": -0.43, "gb": 1451.122, "level": null, "objects": 12377654, "prev": "2026-12-13", "prev_gb": 1457.409, "reason": "growth -6.3 GB (-0.4%), +139447 objects over 2026-12-14"}
- `11:16:44` S3 line, last 10 days: 2026-12-05 $3.60, 2026-12-06 $3.43, 2026-12-07 $3.73, 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01  (Dec 9-13 at the Dec 15 run: $4.83 / $5.05 / $6.25 / $6.86 / $6.32)
- `11:16:44` ⚠ S3 line $7.01 on 2026-12-14 - above the $6 line; the session week's bank fills; Khalid's call
- `11:16:44` service spend 2026-12-10: total $8.09 | Amazon Simple Storage Service $5.05, AWS Lambda $2.26, AmazonCloudWatch $0.34, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:16:44` service spend 2026-12-11: total $9.90 | Amazon Simple Storage Service $6.25, AWS Lambda $2.33, Amazon DynamoDB $0.55, AmazonCloudWatch $0.38, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:16:44` service spend 2026-12-12: total $12.57 | Amazon Simple Storage Service $6.86, AWS Lambda $4.67, AmazonCloudWatch $0.39, Amazon DynamoDB $0.16, AWS Key Management Service $0.15, AWS Secrets Manager $0.12
- `11:16:44` service spend 2026-12-13: total $12.43 | Amazon Simple Storage Service $6.32, AWS Lambda $5.00, AmazonCloudWatch $0.46, Amazon DynamoDB $0.17, AWS Key Management Service $0.13, AWS Secrets Manager $0.12
- `11:16:44` service spend 2026-12-14: total $11.36 | Amazon Simple Storage Service $7.01, AWS Lambda $3.44, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon DynamoDB $0.11, Amazon EC2 Container Registry  $0.09
- `11:16:44` ⚠ CAP list differs from the five of the Dec 15 run ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']: ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi'] - tv-bars under CAP would be its third anomaly hold of December (18:07 Dec 15, 02:07 Dec 16 after the Dec 5 one) - manual release only, Khalid's call
- `11:16:44` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:16:44` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:16:45` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:16:45` storage_selftest live days: {"2026-12-10": {"gb": 1419.073, "objects": 12013266}, "2026-12-11": {"gb": 1427.791, "objects": 12095368}, "2026-12-12": {"gb": 1449.84, "objects": 12199632}, "2026-12-13": {"gb": 1457.409, "objects": 12238207}, "2026-12-14": {"gb": 1451.122, "objects": 12377654}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:16:45` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:16:45` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:16:45` month-to-date top 25: symdir $16.41, polygon-bank $3.28, eia-bank $2.27, outcome-checker $1.13, data-census $1.03, finra-full $0.85, signal-genealogy $0.81, fmp-walker $0.69, feed-catalog $0.50, tv-bars $0.46, bank-histories $0.46, thesis-engine $0.42, katlin $0.41, institutions $0.38, tradingview $0.37, fmp-bank $0.36, wl-engines $0.36, flow-lookthrough $0.34, bank-factors $0.33, worldbank-full $0.32
## C. governor event records since ops 7980 (2026-12-15 11:13 UTC), the relay marker, alarm states

- `11:16:45` event records since the Dec 15 run: 5 | kinds {'anomaly': 2, 'trigger-breach': 1, 'release-cap': 2} | newest spend-governor/events/20261216T020737.664209Z-anomaly.json
- `11:16:45`   20261215T180737.778003Z-anomaly.json
- `11:16:45`   20261215T231923.313932Z-trigger-breach.json
- `11:16:45`   20261215T235138.646043Z-release-cap.json
- `11:16:45`   20261215T235140.146809Z-release-cap.json
- `11:16:45`   20261216T020737.664209Z-anomaly.json
- `11:16:45` non-service records: {'anomaly': 2, 'trigger-breach': 1, 'release-cap': 2} - governor-alerts relayed five at 08:09 Dec 16 (#191-#195: anomaly x2, trigger-breach, release-cap x2); anything beyond those five is not yet on GitHub
- `11:16:45` relay marker 3.1 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:16:45` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:16:45` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:16:45` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:16:45` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:16:45` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:16:45` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:16:45` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:16:45` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:16:45` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:16:45` manifest 2026-12-16T06:33:46.981342+00:00 (engine-manifest.v3): 870 engines with data/ keys of 1008 listed, 1620 declared data/ keys
- `11:16:47` outputs by tier: {'FRESH': 1341, 'STALE': 94, 'DEAD': 161, 'MISSING': 24} (Tue Dec 15, ops 7980: fresh 1285, stale 89, dead 169, missing 24 of 1,567 with 850 engines; Mon Dec 14: 1145 / 223 / 175 / 24)
- `11:16:47` SILENT engines - ALL outputs 54 h - 7 d old (Tue Dec 15: 13; Mon Dec 14: 90, the weekend set): 28
- `11:16:47`   polygon-options-flow: 2 output(s) 136-136 h
- `11:16:47`   naaim: 1 output(s) 114-114 h
- `11:16:47`   liquidity-profile: 1 output(s) 109-109 h
- `11:16:47`   base-rates: 1 output(s) 93-93 h
- `11:16:47`   spx-beaters: 1 output(s) 93-93 h
- `11:16:47`   beaters-grader: 1 output(s) 92-92 h
- `11:16:47`   forward-returns: 1 output(s) 80-80 h
- `11:16:47`   symbol-dictionary: 1 output(s) 78-78 h
- `11:16:47`   ici-flows: 1 output(s) 77-77 h
- `11:16:47`   xbrl-fundamentals: 2 output(s) 77-77 h
- `11:16:47`   spx-history: 1 output(s) 75-75 h
- `11:16:47`   alpha-calibrator: 2 output(s) 74-74 h
- `11:16:47`   gsi-calibrator: 1 output(s) 74-74 h
- `11:16:47`   jsi-calibrator: 1 output(s) 74-74 h
- `11:16:47`   gsi-horizons: 1 output(s) 74-74 h
- `11:16:47`   edge-discovery: 2 output(s) 72-72 h
- `11:16:47`   portwatch: 2 output(s) 72-72 h
- `11:16:47`   fast-filings: 1 output(s) 71-71 h
- `11:16:47`   bagger-engine: 1 output(s) 71-71 h
- `11:16:47`   strategy-portfolio: 1 output(s) 71-71 h
- `11:16:47`   hiring-velocity: 1 output(s) 71-71 h
- `11:16:47`   trade-map: 1 output(s) 70-70 h
- `11:16:47`   asset-discovery: 1 output(s) 70-70 h
- `11:16:47`   brain-compiler: 1 output(s) 70-70 h
- `11:16:47`   provider-window-sentinel: 1 output(s) 69-69 h
- `11:16:47`   ma-target-predictor: 1 output(s) 69-69 h
- `11:16:47`   weekly-ai-review: 1 output(s) 69-69 h
- `11:16:47`   meta-improver: 1 output(s) 61-61 h
- `11:16:47` engines with at least one output < 30 h: 778 of 870 (Tue Dec 15: 761 of 850; Mon Dec 14: 689 of 850)
- `11:16:47` DEAD outputs (>= 7 d), oldest first, 161 total (Dec 15: 169; known: cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:16:47`   data/feedback-summary.json: 5422 h (225.9 d)
- `11:16:47`   data/user-watchlist.json: 5348 h (222.8 d)
- `11:16:47`   data/user-trades-stats.json: 5348 h (222.8 d)
- `11:16:47`   data/user-trades.json: 5348 h (222.8 d)
- `11:16:47`   data/carry-surface/alert-history.json: 4675 h (194.8 d)
- `11:16:47`   data/_alerts/convergence-radar-alerted.json: 4502 h (187.6 d)
- `11:16:47`   data/quiver-congress-cache.json: 4173 h (173.9 d)
- `11:16:47`   data/_cache/chokepoint-irreplaceability.json: 4004 h (166.8 d)
- `11:16:47`   data/ka-config.json: 3719 h (155.0 d)
- `11:16:47`   data/khalid-config.json: 3719 h (155.0 d)
- `11:16:47`   data/_state/fleet-integrity-baseline.json: 3285 h (136.9 d)
- `11:16:47`   data/ecb-confidence.json: 3256 h (135.7 d)
- `11:16:47`   data/audit/inventory.json: 3206 h (133.6 d)
- `11:16:47`   data/calibration-snapshot.json: 3206 h (133.6 d)
- `11:16:47`   data/asymmetric-scorer.json: 3206 h (133.6 d)
- `11:16:47`   data/a2a/decisions.json: 3205 h (133.5 d)
- `11:16:47`   data/a2a/patches.json: 3200 h (133.3 d)
- `11:16:47`   data/a2a/cli-sessions.json: 3184 h (132.7 d)
- `11:16:47`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3178 h (132.4 d)
- `11:16:47`   data/macro-frontrun-sniffer-history.json: 3178 h (132.4 d)
- `11:16:47`   data/_state/d1-classification-cache.json: 3174 h (132.3 d)
- `11:16:47`   data/_state/d1-scan-cursor.json: 3174 h (132.3 d)
- `11:16:47`   data/audit/approvals.json: 3172 h (132.2 d)
- `11:16:47`   data/_alerts/frontrun-sniffer-alert-state.json: 3166 h (131.9 d)
- `11:16:47`   data/frontrun-sniffer-history.json: 3166 h (131.9 d)
- `11:16:47`   data/auction-crisis-alert-state.json: 3165 h (131.9 d)
- `11:16:47`   data/divergence-interpreted-state.json: 3163 h (131.8 d)
- `11:16:47`   data/a2a/threads/0805201645.json: 3160 h (131.7 d)
- `11:16:47`   data/a2a/registry.json: 3141 h (130.9 d)
- `11:16:47`   data/a2a/tasks.json: 3141 h (130.9 d)
- `11:16:47`   data/a2a/stalled.json: 3139 h (130.8 d)
- `11:16:47`   data/_state/fred-categories.json: 3083 h (128.5 d)
- `11:16:47`   data/warm/oecd/flow-triplets.json.gz: 3056 h (127.3 d)
- `11:16:47`   data/warm/portwatch/layer-choice.json: 3037 h (126.5 d)
- `11:16:47`   data/warm/archived-fred/_index.json: 2960 h (123.3 d)
- `11:16:47`   data/tv-bars-status.json: 2951 h (123.0 d)
- `11:16:47`   data/warm/tv-bars/_index.json: 2951 h (123.0 d)
- `11:16:47`   data/warm/tv-bars/_state.json: 2951 h (123.0 d)
- `11:16:47`   data/warm/nyfed-research/_manifest.json: 2922 h (121.7 d)
- `11:16:47`   data/providers/tape/cvd-daily.json: 2888 h (120.4 d)
- `11:16:47`   data/providers/finra/shortvol.json: 2888 h (120.4 d)
- `11:16:47`   data/tape-truth.json: 2888 h (120.4 d)
- `11:16:47`   data/industry-case.json: 2887 h (120.3 d)
- `11:16:47`   data/floor-audit/config.json: 2841 h (118.4 d)
- `11:16:47`   data/warm/worldbank-full/catalog.json.gz: 2746 h (114.4 d)
- `11:16:47`   data/tv-watchlists.json: 2728 h (113.7 d)
- `11:16:47`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2719 h (113.3 d)
- `11:16:47`   data/tv-sources.json: 2711 h (113.0 d)
- `11:16:47`   data/macro-frontrun-sniffer.json: 2362 h (98.4 d)
- `11:16:47`   data/frontrun-sniffer.json: 2362 h (98.4 d)
- `11:16:47`   data/crypto-funding.json: 2359 h (98.3 d)
- `11:16:47`   data/portfolio-manager-brief.json: 2356 h (98.2 d)
- `11:16:47`   data/wealth-plan-snapshot.json: 2350 h (97.9 d)
- `11:16:47`   data/alert-history.json: 2347 h (97.8 d)
- `11:16:47`   data/fomc-calibration.json: 2222 h (92.6 d)
- `11:16:47`   data/history/lev-etf-tilt.json: 2155 h (89.8 d)
- `11:16:47`   data/config/nyfed-pd-spec.json: 2153 h (89.7 d)
- `11:16:47`   data/providers/h41/WLRRAFOIAL.json: 2138 h (89.1 d)
- `11:16:47`   data/composite-snapshots.json: 2136 h (89.0 d)
- `11:16:47`   data/ath.json: 2131 h (88.8 d)
- `11:16:47` outputs that crossed the 7-day line since the Dec 15 run (7-8 d old): 0
- `11:16:47` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:16:47` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-16T02:29:57.503964+00:00 | 2 finding(s)
- `11:16:47`   {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 1, "error_rate_pct": 0.0}
- `11:16:47`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3233, "inflight": 0, "total": 3233}}
- `11:16:47` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:16:47` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:16:47` alarms_in_alarm: none
- `11:16:47` anomaly_held: 0
- `11:16:47` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:16:47` baseline_usd_day: 7.34
- `11:16:47` budget_actual: 123.639
- `11:16:47` budget_forecast: 281.902
- `11:16:47` cap: 600.0
- `11:16:47` capped: 6
- `11:16:47` engines_fresh: 778
- `11:16:47` engines_missed_two_slots: 28
- `11:16:47` event_kinds: {"anomaly": 2, "trigger-breach": 1, "release-cap": 2}
- `11:16:47` events_since_7980: 5
- `11:16:47` held_total: 6
- `11:16:47` meter_top: symdir $16.41; polygon-bank $3.28; eia-bank $2.27; outcome-checker $1.13; data-census $1.03; finra-full $0.85
- `11:16:47` mode: enforce
- `11:16:47` monitor_findings: 2
- `11:16:47` mtd: 123.64
- `11:16:47` newly_dead: 0
- `11:16:47` out_dead: 161
- `11:16:47` out_fresh: 1341
- `11:16:47` out_missing: 24
- `11:16:47` out_stale: 94
- `11:16:47` outputs: 1620
- `11:16:47` projected_eom: 244.97
- `11:16:47` relay_marker_age_h: 3.1
- `11:16:47` s3_usd_recent: 2026-12-10 5.05; 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01
- `11:16:47` stage: NORMAL
- `11:16:47` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:16:47` storage_day: 2026-12-15
- `11:16:47` storage_last_gb: 1451.122
- `11:16:47` storage_last_level: None
- `11:16:47` storage_live_partial_days: none
- `11:16:47` version: 1.6.1
- `11:16:47` versioning: None
- `11:16:47` ✅ daily health status read; nothing changed (stage NORMAL, MTD $123.639, forecast $281.902, CAP 6, ANOM 0, fresh outputs 1341 of 1620)

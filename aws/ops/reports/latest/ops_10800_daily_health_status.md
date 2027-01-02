# ops 10800 - daily health status 2026-12-18 (governor status + caps + events since ops 9972, output freshness, fleet-error-monitor, FMP hold; Friday, day 18 of December; read-only)

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-12-18T11:17:23+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_9972 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2} | 8.85 | 152.195 | 309.095 | 600.0 | 6 | 799 | 40 | {} | 0 | 6 | symdir $23.84; polygon-bank $3.91; eia-bank $2.66; finra-full $1.24; outcome-checker $1.15; data-census $1.04 | enforce | 2 | 152.19 | 4 | 163 | 1408 | 24 | 103 | 1698 | 280.85 | 51.1 | 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-16 | 1486.81 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:17:18` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:17:18` cap $600.0 (budget) | budget limit $600.0 actual $152.195 forecast $309.095
- `11:17:18` thresholds: {"baseline_usd_day": 8.85, "brake_at": 512.54, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 13.53, "freeze_at": 552.54, "freeze_line_floored": false, "frozen_eom": 189.66, "lag_buffer": 8.85, "mtd": 152.19, "projected_eom": 280.85, "reserve": 47.46, "residual_usd_day": 2.11, "sources": {"budget_actual": 152.195, "ce_mtd": 152.195}}
- `11:17:18` held (stage/lever -> count): {"CAP/lambda": 6}
- `11:17:18` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'justhodl-tv-bars', 'ofrapi']
- `11:17:18` anomaly held (ANOM): none
- `11:17:18` fuse: {"checked_at": "2026-12-18T11:07:37.706040+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 4.13, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.68], ["justhodl-polygon-bank", 1.38], ["justhodl-eia-bank", 0.62], ["justhodl-signal-scorecard", 0.16], ["justhodl-snb", 0.08], ["justhodl-cycle-features", 0.06], ["justhodl-apac-leadlag", 0.03], ["justhodl-sdmx-walker", 0.03]]}
- `11:17:18` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 26 functions ran, fleet $4.13/day; month-to-date top: justhodl-symdir $23.84, justhodl-polygon-bank $3.91, justhodl-eia-bank $2.66"], "mode": "enforce", "mtd": 152.19, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 8.85, "brake_at": 512.52, "budget_forecast": 309.095, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 13.54, "freeze_at": 552.52, "freeze_line_floored": false, "frozen_eom": 189.67, "lag_buffer": 8.85, "mtd": 152.19, "projected_eom": 280.91, "reserve": 47.48, "residual_source": "min7", "residual_usd_day": 2.11, "sources": {"budget
- `11:17:18` cadence sentinel: {"checked": 952, "checked_at": "2026-12-18T00:07:37.852341+00:00", "day": "2026-12-18", "errors": [], "violators": []} | fixed entries: 0
- `11:17:18` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:17:18` meter: {"active": 26, "daily": {"2026-12-04": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [8.0, 7.8e-05], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [7.0, 2.6e-05], "benzinga-news-agent": [3.0, 3.4e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [5.0, 0.000249], "bond-indices-agent": [6.0, 0.000648], "census-economic-agent": [5.0, 0.000174], "cftc-futures-positioning-agent": [9.0, 0.000215], "chatgpt-agent-api": [4.0, 0.0], "coinmarketcap-agent": [2.0, 1.8e-05], "daily-liquidity-report": [1.0, 9.7e-05], "dollar-strength-agent": [6.0, 0.000635], "eia-energy-agent": [1.0, 6.7e-05], "enhanced-repo-agent": [7.0, 7.8e-05], "fedliquidityapi": [8.
- `11:17:18` storage: day 2026-12-16 | versioning None | warn_days None | trip_days None
- `11:17:18` storage last assessment: {"day": "2026-12-15", "delta_gb": 35.69, "delta_objects": 214885, "delta_pct": 2.46, "gb": 1486.81, "level": null, "objects": 12592539, "prev": "2026-12-14", "prev_gb": 1451.122, "reason": "growth +35.7 GB (+2.5%), +214885 objects over 2026-12-15"}
- `11:17:18` S3 line, last 10 days: 2026-12-06 $3.43, 2026-12-07 $3.73, 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32, 2026-12-14 $7.01, 2026-12-15 $6.94  (Dec 11-15 at the Dec 17 run: $6.25 / $6.86 / $6.32 / $7.01 / $6.94)
- `11:17:18` ⚠ S3 line $6.94 on 2026-12-15 - above the $6 line; the session week's bank fills; Khalid's call
- `11:17:18` service spend 2026-12-11: total $9.90 | Amazon Simple Storage Service $6.25, AWS Lambda $2.33, Amazon DynamoDB $0.55, AmazonCloudWatch $0.38, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:17:18` service spend 2026-12-12: total $12.57 | Amazon Simple Storage Service $6.86, AWS Lambda $4.67, AmazonCloudWatch $0.39, Amazon DynamoDB $0.16, AWS Key Management Service $0.15, AWS Secrets Manager $0.12
- `11:17:18` service spend 2026-12-13: total $12.43 | Amazon Simple Storage Service $6.32, AWS Lambda $5.00, AmazonCloudWatch $0.46, Amazon DynamoDB $0.17, AWS Key Management Service $0.13, AWS Secrets Manager $0.12
- `11:17:18` service spend 2026-12-14: total $11.36 | Amazon Simple Storage Service $7.01, AWS Lambda $3.44, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon DynamoDB $0.11, Amazon EC2 Container Registry  $0.09
- `11:17:18` service spend 2026-12-15: total $13.91 | Amazon Simple Storage Service $6.94, AWS Lambda $5.89, AmazonCloudWatch $0.44, Amazon DynamoDB $0.17, AWS Secrets Manager $0.12, AWS Key Management Service $0.11
- `11:17:18` ⚠ storage fuse has not assessed a day past 2026-12-16 (it should read 2026-12-17 by a Dec 18 11 UTC run)
- `11:17:18` ⚠ justhodl-tv-bars has 3 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:18` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:17:19` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:17:19` storage_selftest live days: {"2026-12-12": {"gb": 1449.84, "objects": 12199632}, "2026-12-13": {"gb": 1457.409, "objects": 12238207}, "2026-12-14": {"gb": 1451.122, "objects": 12377654}, "2026-12-15": {"gb": 1486.81, "objects": 12592539}, "2026-12-16": {"gb": 1482.976, "objects": 12737583}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:17:19` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-tv-bars', 0.46347, '2026-12-16T02:07:37.664209+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:17:19` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "justhodl-symdir": {"at": "2026-12-15T23:51:38.646043+00:00", "mtd_at_release": 13.981054, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "justhodl-tv-bars": {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these
- `11:17:19` month-to-date top 25: symdir $23.84, polygon-bank $3.91, eia-bank $2.66, finra-full $1.24, outcome-checker $1.15, data-census $1.04, signal-genealogy $0.86, fmp-walker $0.79, bank-histories $0.51, feed-catalog $0.50, thesis-engine $0.50, tv-bars $0.46, katlin $0.45, wl-engines $0.43, institutions $0.43, tradingview $0.42, fmp-bank $0.41, flow-lookthrough $0.40, bank-factors $0.40, ecb-deep $0.35
## C. governor event records since ops 9972 (2026-12-17 11:13 UTC), the relay marker, alarm states

- `11:17:19` event records since the Dec 17 run: 0 | kinds {} | newest -
- `11:17:19` relay marker 51.1 h old: 3 relayed keys | {"last_key": "***.664209Z-anomaly.json", "updated": "2026-12-16T08:09:08.416315Z", "issues_opened": 5}
- `11:17:19` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:17:19` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:17:19` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:17:19` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:17:19` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:17:19` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:17:19` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:17:19` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:17:19` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:17:20` manifest 2026-12-18T01:14:34.933747+00:00 (engine-manifest.v3): 892 engines with data/ keys of 1031 listed, 1698 declared data/ keys
- `11:17:23` outputs by tier: {'FRESH': 1408, 'STALE': 103, 'DEAD': 163, 'MISSING': 24} (Thu Dec 17, ops 9972: fresh 1397, stale 102, dead 161, missing 24 of 1,684 with 890 engines; Wed Dec 16: 1341 / 94 / 161 / 24)
- `11:17:23` SILENT engines - ALL outputs 54 h - 7 d old (Thu Dec 17: 36, Sunday + Monday weekly sets at 70-117 h; Wed Dec 16: 28): 40
- `11:17:23`   liquidity-profile: 1 output(s) 157-157 h
- `11:17:23`   base-rates: 1 output(s) 141-141 h
- `11:17:23`   spx-beaters: 1 output(s) 141-141 h
- `11:17:23`   beaters-grader: 1 output(s) 140-140 h
- `11:17:23`   forward-returns: 1 output(s) 128-128 h
- `11:17:23`   symbol-dictionary: 1 output(s) 126-126 h
- `11:17:23`   xbrl-fundamentals: 2 output(s) 125-125 h
- `11:17:23`   spx-history: 1 output(s) 123-123 h
- `11:17:23`   alpha-calibrator: 2 output(s) 122-122 h
- `11:17:23`   gsi-calibrator: 1 output(s) 122-122 h
- `11:17:23`   jsi-calibrator: 1 output(s) 122-122 h
- `11:17:23`   gsi-horizons: 1 output(s) 122-122 h
- `11:17:23`   edge-discovery: 2 output(s) 120-120 h
- `11:17:23`   fast-filings: 1 output(s) 119-119 h
- `11:17:23`   bagger-engine: 1 output(s) 119-119 h
- `11:17:23`   strategy-portfolio: 1 output(s) 119-119 h
- `11:17:23`   hiring-velocity: 1 output(s) 119-119 h
- `11:17:23`   provider-window-sentinel: 1 output(s) 117-117 h
- `11:17:23`   ma-target-predictor: 1 output(s) 117-117 h
- `11:17:23`   weekly-ai-review: 1 output(s) 117-117 h
- `11:17:23`   meta-improver: 1 output(s) 109-109 h
- `11:17:23`   fabrication-weekly: 1 output(s) 101-101 h
- `11:17:23`   playbook-engine: 2 output(s) 100-100 h
- `11:17:23`   13f-clone-alpha: 1 output(s) 99-99 h
- `11:17:23`   sec-bulk: 1 output(s) 98-98 h
- `11:17:23`   bis-crossborder: 1 output(s) 97-97 h
- `11:17:23`   seasonality: 1 output(s) 96-96 h
- `11:17:23`   smart-money-13f: 1 output(s) 96-96 h
- `11:17:23`   buyback-scanner: 1 output(s) 95-95 h
- `11:17:23`   index-inclusion: 1 output(s) 94-94 h
- `11:17:23`   whales: 1 output(s) 94-94 h
- `11:17:23`   signal-orthogonality: 1 output(s) 87-87 h
- `11:17:23`   methodology-scout: 3 output(s) 81-81 h
- `11:17:23`   fundamental-census: 4 output(s) 77-77 h
- `11:17:23`   signal-halflife: 2 output(s) 73-73 h
- `11:17:23`   imf-full: 2 output(s) 72-72 h
- `11:17:23`   nyfed-dealer-survey: 1 output(s) 67-67 h
- `11:17:23`   inventory-drawdown: 1 output(s) 60-60 h
- `11:17:23`   capital-inflows-countries: 1 output(s) 60-60 h
- `11:17:23`   world-data: 3 output(s) 55-55 h
- `11:17:23` engines with at least one output < 30 h: 799 of 892 (Thu Dec 17: 800 of 890; Wed Dec 16: 778 of 870)
- `11:17:23` DEAD outputs (>= 7 d), oldest first, 163 total (Dec 17: 161; known: etf-holdings-research + massive-standin tickers crossed Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):
- `11:17:23`   data/feedback-summary.json: 5470 h (227.9 d)
- `11:17:23`   data/user-watchlist.json: 5396 h (224.8 d)
- `11:17:23`   data/user-trades-stats.json: 5396 h (224.8 d)
- `11:17:23`   data/user-trades.json: 5396 h (224.8 d)
- `11:17:23`   data/carry-surface/alert-history.json: 4723 h (196.8 d)
- `11:17:23`   data/_alerts/convergence-radar-alerted.json: 4550 h (189.6 d)
- `11:17:23`   data/quiver-congress-cache.json: 4221 h (175.9 d)
- `11:17:23`   data/_cache/chokepoint-irreplaceability.json: 4052 h (168.8 d)
- `11:17:23`   data/ka-config.json: 3767 h (157.0 d)
- `11:17:23`   data/khalid-config.json: 3767 h (157.0 d)
- `11:17:23`   data/_state/fleet-integrity-baseline.json: 3333 h (138.9 d)
- `11:17:23`   data/ecb-confidence.json: 3304 h (137.7 d)
- `11:17:23`   data/audit/inventory.json: 3254 h (135.6 d)
- `11:17:23`   data/calibration-snapshot.json: 3254 h (135.6 d)
- `11:17:23`   data/asymmetric-scorer.json: 3254 h (135.6 d)
- `11:17:23`   data/a2a/decisions.json: 3253 h (135.5 d)
- `11:17:23`   data/a2a/patches.json: 3248 h (135.3 d)
- `11:17:23`   data/a2a/cli-sessions.json: 3232 h (134.7 d)
- `11:17:23`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3226 h (134.4 d)
- `11:17:23`   data/macro-frontrun-sniffer-history.json: 3226 h (134.4 d)
- `11:17:23`   data/_state/d1-classification-cache.json: 3222 h (134.3 d)
- `11:17:23`   data/_state/d1-scan-cursor.json: 3222 h (134.3 d)
- `11:17:23`   data/audit/approvals.json: 3220 h (134.2 d)
- `11:17:23`   data/_alerts/frontrun-sniffer-alert-state.json: 3214 h (133.9 d)
- `11:17:23`   data/frontrun-sniffer-history.json: 3214 h (133.9 d)
- `11:17:23`   data/auction-crisis-alert-state.json: 3213 h (133.9 d)
- `11:17:23`   data/divergence-interpreted-state.json: 3211 h (133.8 d)
- `11:17:23`   data/a2a/threads/0805201645.json: 3208 h (133.7 d)
- `11:17:23`   data/a2a/registry.json: 3189 h (132.9 d)
- `11:17:23`   data/a2a/tasks.json: 3189 h (132.9 d)
- `11:17:23`   data/a2a/stalled.json: 3187 h (132.8 d)
- `11:17:23`   data/_state/fred-categories.json: 3131 h (130.5 d)
- `11:17:23`   data/warm/oecd/flow-triplets.json.gz: 3104 h (129.3 d)
- `11:17:23`   data/warm/portwatch/layer-choice.json: 3085 h (128.5 d)
- `11:17:23`   data/warm/archived-fred/_index.json: 3008 h (125.3 d)
- `11:17:23`   data/tv-bars-status.json: 2999 h (125.0 d)
- `11:17:23`   data/warm/tv-bars/_index.json: 2999 h (125.0 d)
- `11:17:23`   data/warm/tv-bars/_state.json: 2999 h (125.0 d)
- `11:17:23`   data/warm/nyfed-research/_manifest.json: 2970 h (123.7 d)
- `11:17:23`   data/providers/tape/cvd-daily.json: 2936 h (122.4 d)
- `11:17:23`   data/providers/finra/shortvol.json: 2936 h (122.4 d)
- `11:17:23`   data/tape-truth.json: 2936 h (122.4 d)
- `11:17:23`   data/industry-case.json: 2935 h (122.3 d)
- `11:17:23`   data/floor-audit/config.json: 2889 h (120.4 d)
- `11:17:23`   data/warm/worldbank-full/catalog.json.gz: 2794 h (116.4 d)
- `11:17:23`   data/tv-watchlists.json: 2776 h (115.7 d)
- `11:17:23`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2767 h (115.3 d)
- `11:17:23`   data/tv-sources.json: 2759 h (115.0 d)
- `11:17:23`   data/macro-frontrun-sniffer.json: 2410 h (100.4 d)
- `11:17:23`   data/frontrun-sniffer.json: 2410 h (100.4 d)
- `11:17:23`   data/portfolio-manager-brief.json: 2404 h (100.2 d)
- `11:17:23`   data/wealth-plan-snapshot.json: 2398 h (99.9 d)
- `11:17:23`   data/alert-history.json: 2395 h (99.8 d)
- `11:17:23`   data/fomc-calibration.json: 2270 h (94.6 d)
- `11:17:23`   data/history/lev-etf-tilt.json: 2203 h (91.8 d)
- `11:17:23`   data/config/nyfed-pd-spec.json: 2201 h (91.7 d)
- `11:17:23`   data/providers/h41/WLRRAFOIAL.json: 2186 h (91.1 d)
- `11:17:23`   data/composite-snapshots.json: 2184 h (91.0 d)
- `11:17:23`   data/ath.json: 2179 h (90.8 d)
- `11:17:23`   data/auction-tenor-signals.json: 2175 h (90.6 d)
- `11:17:23` outputs that crossed the 7-day line since the Dec 17 run (7-8 d old): 4
- `11:17:23`   data/sec-cik-ticker-map.json: 8.0 d
- `11:17:23`   data/option-flow-research.json: 7.7 d
- `11:17:23`   data/polygon-options-flow.json: 7.7 d
- `11:17:23`   data/provider-fund-flow-research.json: 7.6 d
- `11:17:23` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/retail-flow/history.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:17:23` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-18T02:30:02.355118+00:00 | 2 finding(s)
- `11:17:23`   {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 15, "errors": 0, "throttles": 29, "error_rate_pct": 0.0}
- `11:17:23`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3541, "inflight": 0, "total": 3541}}
- `11:17:23` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:17:23` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:17:23` alarms_in_alarm: none
- `11:17:23` anomaly_held: 0
- `11:17:23` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 3, "openbb-websocket-handler": 2}
- `11:17:23` baseline_usd_day: 8.85
- `11:17:23` budget_actual: 152.195
- `11:17:23` budget_forecast: 309.095
- `11:17:23` cap: 600.0
- `11:17:23` capped: 6
- `11:17:23` engines_fresh: 799
- `11:17:23` engines_missed_two_slots: 40
- `11:17:23` event_kinds: {}
- `11:17:23` events_since_9972: 0
- `11:17:23` held_total: 6
- `11:17:23` meter_top: symdir $23.84; polygon-bank $3.91; eia-bank $2.66; finra-full $1.24; outcome-checker $1.15; data-census $1.04
- `11:17:23` mode: enforce
- `11:17:23` monitor_findings: 2
- `11:17:23` mtd: 152.19
- `11:17:23` newly_dead: 4
- `11:17:23` out_dead: 163
- `11:17:23` out_fresh: 1408
- `11:17:23` out_missing: 24
- `11:17:23` out_stale: 103
- `11:17:23` outputs: 1698
- `11:17:23` projected_eom: 280.85
- `11:17:23` relay_marker_age_h: 51.1
- `11:17:23` s3_usd_recent: 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32; 2026-12-14 7.01; 2026-12-15 6.94
- `11:17:23` stage: NORMAL
- `11:17:23` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:17:23` storage_day: 2026-12-16
- `11:17:23` storage_last_gb: 1486.81
- `11:17:23` storage_last_level: None
- `11:17:23` storage_live_partial_days: none
- `11:17:23` version: 1.6.1
- `11:17:23` versioning: None
- `11:17:23` ✅ daily health status read; nothing changed (stage NORMAL, MTD $152.195, forecast $309.095, CAP 6, ANOM 0, fresh outputs 1408 of 1698)

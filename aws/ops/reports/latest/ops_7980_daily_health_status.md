# ops 7980 - daily health status 2026-12-15 (governor status + caps + events since ops 7954, output freshness, fleet-error-monitor, FMP hold; Tuesday, day 15 of December, during a live build session; read-only)

**Status:** success  
**Duration:** 8.7s  
**Finished:** 2026-12-15T11:16:35+00:00  

## Data

| alarms_in_alarm | anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_7954 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2} | 7.34 | 110.233 | 308.941 | 600.0 | 5 | 761 | 13 | {} | 0 | 5 | symdir $11.23; polygon-bank $3.07; eia-bank $2.11; outcome-checker $1.12; data-census $1.02; signal-genealogy $0.79 | enforce | 2 | 110.23 | 3 | 169 | 1285 | 24 | 89 | 1567 | 238.9 | 45.4 | 2026-12-09 4.83; 2026-12-10 5.05; 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-14 | 1457.409 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:16:29` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:16:29` cap $600.0 (budget) | budget limit $600.0 actual $110.233 forecast $308.941
- `11:16:29` thresholds: {"baseline_usd_day": 7.34, "brake_at": 518.07, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 16.53, "freeze_at": 558.07, "freeze_line_floored": false, "frozen_eom": 142.16, "lag_buffer": 7.34, "mtd": 110.23, "projected_eom": 238.9, "reserve": 41.93, "residual_usd_day": 1.49, "sources": {"budget_actual": 110.233, "ce_mtd": 110.2332}}
- `11:16:29` held (stage/lever -> count): {"CAP/lambda": 5}
- `11:16:29` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:16:29` anomaly held (ANOM): none
- `11:16:29` fuse: {"checked_at": "2026-12-15T11:07:37.763725+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 4.01, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-imf-full", 1.45], ["justhodl-port-cargo", 0.91], ["justhodl-provider-series", 0.62], ["justhodl-symdir", 0.47], ["justhodl-signal-scorecard", 0.16], ["justhodl-eia-series", 0.1], ["justhodl-cycle-features", 0.08], ["justhodl-snb", 0.07]]}
- `11:16:29` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 30 functions ran, fleet $4.01/day; month-to-date top: justhodl-symdir $11.23, justhodl-polygon-bank $3.07, justhodl-eia-bank $2.11"], "mode": "enforce", "mtd": 110.23, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.34, "brake_at": 518.06, "budget_forecast": 308.941, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 16.54, "freeze_at": 558.06, "freeze_line_floored": false, "frozen_eom": 142.17, "lag_buffer": 7.34, "mtd": 110.23, "projected_eom": 238.95, "reserve": 41.94, "residual_source": "min7", "residual_usd_day": 1.49, "sources": {"budget
- `11:16:29` cadence sentinel: {"checked": 914, "checked_at": "2026-12-15T00:07:38.215856+00:00", "day": "2026-12-15", "errors": [], "violators": []} | fixed entries: 0
- `11:16:29` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:16:29` meter: {"active": 30, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:16:29` storage: day 2026-12-14 | versioning None | warn_days None | trip_days None
- `11:16:29` storage last assessment: {"day": "2026-12-13", "delta_gb": 7.57, "delta_objects": 38575, "delta_pct": 0.52, "gb": 1457.409, "level": null, "objects": 12238207, "prev": "2026-12-12", "prev_gb": 1449.84, "reason": "growth +7.6 GB (+0.5%), +38575 objects over 2026-12-13"}
- `11:16:29` S3 line, last 10 days: 2026-12-04 $3.81, 2026-12-05 $3.60, 2026-12-06 $3.43, 2026-12-07 $3.73, 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25, 2026-12-12 $6.86, 2026-12-13 $6.32  (Dec 8-12 at the Dec 14 run: $4.24 / $4.83 / $5.05 / $6.25 / $6.86)
- `11:16:29` ⚠ S3 line $6.32 on 2026-12-13 - above the $6 line; the session week's bank fills; Khalid's call
- `11:16:29` service spend 2026-12-09: total $7.46 | Amazon Simple Storage Service $4.83, AWS Lambda $1.86, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:16:29` service spend 2026-12-10: total $8.09 | Amazon Simple Storage Service $5.05, AWS Lambda $2.26, AmazonCloudWatch $0.34, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:16:29` service spend 2026-12-11: total $9.90 | Amazon Simple Storage Service $6.25, AWS Lambda $2.33, Amazon DynamoDB $0.55, AmazonCloudWatch $0.38, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:16:29` service spend 2026-12-12: total $12.57 | Amazon Simple Storage Service $6.86, AWS Lambda $4.67, AmazonCloudWatch $0.39, Amazon DynamoDB $0.16, AWS Key Management Service $0.15, AWS Secrets Manager $0.12
- `11:16:29` service spend 2026-12-13: total $12.43 | Amazon Simple Storage Service $6.32, AWS Lambda $5.00, AmazonCloudWatch $0.46, Amazon DynamoDB $0.17, AWS Key Management Service $0.13, AWS Secrets Manager $0.12
- `11:16:29` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:16:29` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:16:29` storage_selftest live days: {"2026-12-09": {"gb": 1412.898, "objects": 11942514}, "2026-12-10": {"gb": 1419.073, "objects": 12013266}, "2026-12-11": {"gb": 1427.791, "objects": 12095368}, "2026-12-12": {"gb": 1449.84, "objects": 12199632}, "2026-12-13": {"gb": 1457.409, "objects": 12238207}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:16:29` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:16:29` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:16:29` month-to-date top 25: symdir $11.23, polygon-bank $3.07, eia-bank $2.11, outcome-checker $1.12, data-census $1.02, signal-genealogy $0.79, fmp-walker $0.64, finra-full $0.64, feed-catalog $0.50, bank-histories $0.42, katlin $0.40, thesis-engine $0.38, tradingview $0.35, institutions $0.35, fmp-bank $0.34, wl-engines $0.33, worldbank-full $0.32, bank-factors $0.31, flow-lookthrough $0.31, tv-bars $0.29
## C. governor event records since ops 7954 (2026-12-14 11:13 UTC), the relay marker, alarm states

- `11:16:30` event records since the Dec 14 run: 0 | kinds {} | newest -
- `11:16:30` relay marker 45.4 h old: 3 relayed keys | {"last_key": "***.964507Z-anomaly-release.json", "updated": "2026-12-13T13:49:58.667080Z", "issues_opened": 2}
- `11:16:30` alarm justhodl-event-breaker-open: OK since 2026-10-17 01:56:54.883000+00:00
- `11:16:30` alarm justhodl-guard-lambda-concurrency: OK since 2026-10-16 19:48:24.871000+00:00
- `11:16:30` alarm justhodl-guard-lambda-invocations-1h: OK since 2026-12-13 23:25:09.196000+00:00
- `11:16:30` alarm justhodl-runaway-concurrency: OK since 2026-10-17 01:55:30.606000+00:00
- `11:16:30` alarm justhodl-runaway-duration: OK since 2026-10-17 01:56:37.875000+00:00
- `11:16:30` alarm justhodl-runaway-invocations: OK since 2026-10-17 01:55:38.491000+00:00
- `11:16:30` alarm justhodl-s3-live-bucket-size: OK since 2026-10-18 19:38:02.001000+00:00
- `11:16:30` alarm justhodl-spend-governor-errors: OK since 2026-11-03 07:22:35.553000+00:00
- `11:16:30` alarm justhodl-spend-governor-heartbeat: OK since 2026-10-16 21:01:44.037000+00:00
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:16:30` manifest 2026-12-13T23:52:51.298574+00:00 (engine-manifest.v3): 850 engines with data/ keys of 988 listed, 1567 declared data/ keys
- `11:16:35` outputs by tier: {'FRESH': 1285, 'DEAD': 169, 'STALE': 89, 'MISSING': 24} (Mon Dec 14, ops 7954: fresh 1145, stale 223, dead 175, missing 24 of 1,567 with 850 engines; Sun Dec 13: 1126 / 219 / 176 / 24 of 1,545)
- `11:16:35` SILENT engines - ALL outputs 54 h - 7 d old (Mon Dec 14: 90, the weekend set; Tue Dec 8: 41): 13
- `11:16:35`   nyfed-dealer-survey: 1 output(s) 163-163 h
- `11:16:35`   inventory-drawdown: 1 output(s) 156-156 h
- `11:16:35`   polygon-options-flow: 2 output(s) 112-112 h
- `11:16:35`   naaim: 1 output(s) 90-90 h
- `11:16:35`   liquidity-profile: 1 output(s) 85-85 h
- `11:16:35`   treasury-noise: 2 output(s) 70-70 h
- `11:16:35`   base-rates: 1 output(s) 69-69 h
- `11:16:35`   spx-beaters: 1 output(s) 69-69 h
- `11:16:35`   beaters-grader: 1 output(s) 68-68 h
- `11:16:35`   wl-engines: 3 output(s) 60-61 h
- `11:16:35`   thesis-engine: 2 output(s) 60-60 h
- `11:16:35`   forward-returns: 1 output(s) 56-56 h
- `11:16:35`   symbol-dictionary: 1 output(s) 54-54 h
- `11:16:35` engines with at least one output < 30 h: 761 of 850 (Mon Dec 14: 689 of 850; Sun Dec 13: 670 of 842)
- `11:16:35` DEAD outputs (>= 7 d), oldest first, 169 total (Dec 14: 175; known: cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, imf-full manifest, the monthly set fund-owners / warroom-weights / *-census):
- `11:16:35`   data/feedback-summary.json: 5398 h (224.9 d)
- `11:16:35`   data/user-watchlist.json: 5324 h (221.8 d)
- `11:16:35`   data/user-trades-stats.json: 5324 h (221.8 d)
- `11:16:35`   data/user-trades.json: 5324 h (221.8 d)
- `11:16:35`   data/carry-surface/alert-history.json: 4651 h (193.8 d)
- `11:16:35`   data/_alerts/convergence-radar-alerted.json: 4478 h (186.6 d)
- `11:16:35`   data/quiver-congress-cache.json: 4149 h (172.9 d)
- `11:16:35`   data/_cache/chokepoint-irreplaceability.json: 3980 h (165.8 d)
- `11:16:35`   data/ka-config.json: 3695 h (154.0 d)
- `11:16:35`   data/khalid-config.json: 3695 h (154.0 d)
- `11:16:35`   data/_state/fleet-integrity-baseline.json: 3261 h (135.9 d)
- `11:16:35`   data/ecb-confidence.json: 3232 h (134.7 d)
- `11:16:35`   data/audit/inventory.json: 3182 h (132.6 d)
- `11:16:35`   data/calibration-snapshot.json: 3182 h (132.6 d)
- `11:16:35`   data/asymmetric-scorer.json: 3182 h (132.6 d)
- `11:16:35`   data/a2a/decisions.json: 3181 h (132.5 d)
- `11:16:35`   data/a2a/patches.json: 3176 h (132.3 d)
- `11:16:35`   data/a2a/cli-sessions.json: 3160 h (131.7 d)
- `11:16:35`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3154 h (131.4 d)
- `11:16:35`   data/macro-frontrun-sniffer-history.json: 3154 h (131.4 d)
- `11:16:35`   data/_state/d1-classification-cache.json: 3150 h (131.3 d)
- `11:16:35`   data/_state/d1-scan-cursor.json: 3150 h (131.3 d)
- `11:16:35`   data/audit/approvals.json: 3148 h (131.2 d)
- `11:16:35`   data/_alerts/frontrun-sniffer-alert-state.json: 3142 h (130.9 d)
- `11:16:35`   data/frontrun-sniffer-history.json: 3142 h (130.9 d)
- `11:16:35`   data/auction-crisis-alert-state.json: 3141 h (130.9 d)
- `11:16:35`   data/divergence-interpreted-state.json: 3139 h (130.8 d)
- `11:16:35`   data/a2a/threads/0805201645.json: 3136 h (130.7 d)
- `11:16:35`   data/a2a/registry.json: 3117 h (129.9 d)
- `11:16:35`   data/a2a/tasks.json: 3117 h (129.9 d)
- `11:16:35`   data/a2a/stalled.json: 3115 h (129.8 d)
- `11:16:35`   data/_state/fred-categories.json: 3059 h (127.5 d)
- `11:16:35`   data/warm/oecd/flow-triplets.json.gz: 3032 h (126.3 d)
- `11:16:35`   data/warm/portwatch/layer-choice.json: 3013 h (125.5 d)
- `11:16:35`   data/warm/archived-fred/_index.json: 2936 h (122.3 d)
- `11:16:35`   data/tv-bars-status.json: 2927 h (122.0 d)
- `11:16:35`   data/warm/tv-bars/_index.json: 2927 h (122.0 d)
- `11:16:35`   data/warm/tv-bars/_state.json: 2927 h (122.0 d)
- `11:16:35`   data/warm/nyfed-research/_manifest.json: 2898 h (120.7 d)
- `11:16:35`   data/providers/tape/cvd-daily.json: 2864 h (119.4 d)
- `11:16:35`   data/providers/finra/shortvol.json: 2864 h (119.4 d)
- `11:16:35`   data/tape-truth.json: 2864 h (119.4 d)
- `11:16:35`   data/industry-case.json: 2863 h (119.3 d)
- `11:16:35`   data/floor-audit/config.json: 2817 h (117.4 d)
- `11:16:35`   data/warm/worldbank-full/catalog.json.gz: 2722 h (113.4 d)
- `11:16:35`   data/tv-watchlists.json: 2704 h (112.7 d)
- `11:16:35`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2695 h (112.3 d)
- `11:16:35`   data/tv-sources.json: 2687 h (112.0 d)
- `11:16:35`   data/macro-frontrun-sniffer.json: 2338 h (97.4 d)
- `11:16:35`   data/frontrun-sniffer.json: 2338 h (97.4 d)
- `11:16:35`   data/crypto-funding.json: 2335 h (97.3 d)
- `11:16:35`   data/portfolio-manager-brief.json: 2332 h (97.2 d)
- `11:16:35`   data/wealth-plan-snapshot.json: 2326 h (96.9 d)
- `11:16:35`   data/alert-history.json: 2323 h (96.8 d)
- `11:16:35`   data/fomc-calibration.json: 2198 h (91.6 d)
- `11:16:35`   data/history/lev-etf-tilt.json: 2131 h (88.8 d)
- `11:16:35`   data/config/nyfed-pd-spec.json: 2129 h (88.7 d)
- `11:16:35`   data/providers/h41/WLRRAFOIAL.json: 2114 h (88.1 d)
- `11:16:35`   data/composite-snapshots.json: 2112 h (88.0 d)
- `11:16:35`   data/ath.json: 2107 h (87.8 d)
- `11:16:35` outputs that crossed the 7-day line since the Dec 14 run (7-8 d old): 3
- `11:16:35`   data/congress-party-map.json: 7.9 d
- `11:16:35`   data/dealer-gex.json: 7.6 d
- `11:16:35`   data/option-population-research.json: 7.6 d
- `11:16:35` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/activist-radar.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:16:35` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-15T02:29:58.369857+00:00 | 2 finding(s)
- `11:16:35`   {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 2, "error_rate_pct": 0.0}
- `11:16:35`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3235, "inflight": 0, "total": 3235}}
- `11:16:35` data/warm/fmp/manifest.json 11.6 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:16:35` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:16:35` alarms_in_alarm: none
- `11:16:35` anomaly_held: 0
- `11:16:35` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2}
- `11:16:35` baseline_usd_day: 7.34
- `11:16:35` budget_actual: 110.233
- `11:16:35` budget_forecast: 308.941
- `11:16:35` cap: 600.0
- `11:16:35` capped: 5
- `11:16:35` engines_fresh: 761
- `11:16:35` engines_missed_two_slots: 13
- `11:16:35` event_kinds: {}
- `11:16:35` events_since_7954: 0
- `11:16:35` held_total: 5
- `11:16:35` meter_top: symdir $11.23; polygon-bank $3.07; eia-bank $2.11; outcome-checker $1.12; data-census $1.02; signal-genealogy $0.79
- `11:16:35` mode: enforce
- `11:16:35` monitor_findings: 2
- `11:16:35` mtd: 110.23
- `11:16:35` newly_dead: 3
- `11:16:35` out_dead: 169
- `11:16:35` out_fresh: 1285
- `11:16:35` out_missing: 24
- `11:16:35` out_stale: 89
- `11:16:35` outputs: 1567
- `11:16:35` projected_eom: 238.9
- `11:16:35` relay_marker_age_h: 45.4
- `11:16:35` s3_usd_recent: 2026-12-09 4.83; 2026-12-10 5.05; 2026-12-11 6.25; 2026-12-12 6.86; 2026-12-13 6.32
- `11:16:35` stage: NORMAL
- `11:16:35` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:16:35` storage_day: 2026-12-14
- `11:16:35` storage_last_gb: 1457.409
- `11:16:35` storage_last_level: None
- `11:16:35` storage_live_partial_days: none
- `11:16:35` version: 1.6.1
- `11:16:35` versioning: None
- `11:16:35` ✅ daily health status read; nothing changed (stage NORMAL, MTD $110.233, forecast $308.941, CAP 5, ANOM 0, fresh outputs 1285 of 1567)

# ops 7697 - daily health status 2026-12-13 (governor status + caps + events since ops 7317, output freshness, fleet-error-monitor, FMP hold; Sunday, day 13 of December, after an overnight build session; read-only)

**Status:** success  
**Duration:** 8.8s  
**Finished:** 2026-12-13T11:19:04+00:00  

## Data

| anomaly_held | anomaly_holds_month | baseline_usd_day | budget_actual | budget_forecast | cap | capped | engines_fresh | engines_missed_two_slots | event_kinds | events_since_7317 | held_total | meter_top | mode | monitor_findings | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | relay_marker_age_h | s3_usd_recent | stage | stage_since | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | version | versioning |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2} | 7.16 | 84.223 | 253.448 | 600.0 | 5 | 670 | 29 | {"operator-hold": 3, "anomaly": 2, "anomaly-release": 3} | 8 | 5 | symdir $7.62; polygon-bank $2.58; eia-bank $1.78; outcome-checker $1.11; data-census $1.00; signal-genealogy $0.67 | enforce | 2 | 84.22 | 34 | 176 | 1126 | 24 | 219 | 1545 | 224.14 | 10.8 | 2026-12-07 3.73; 2026-12-08 4.24; 2026-12-09 4.83; 2026-12-10 5.05; 2026-12-11 6.25 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 2026-12-12 | 1427.791 | None | none | 1.6.1 | None |

## Log
## A. governor status

- `11:18:57` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:57` cap $600.0 (budget) | budget limit $600.0 actual $84.223 forecast $253.448
- `11:18:57` thresholds: {"baseline_usd_day": 7.16, "brake_at": 514.94, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 18.53, "freeze_at": 554.94, "freeze_line_floored": false, "frozen_eom": 119.28, "lag_buffer": 7.16, "mtd": 84.22, "projected_eom": 224.14, "reserve": 45.06, "residual_usd_day": 1.51, "sources": {"budget_actual": 84.223, "ce_mtd": 84.2228}}
- `11:18:57` held (stage/lever -> count): {"CAP/lambda": 5}
- `11:18:57` capped (CAP, manual release only): ['ecb-data-daily-updater', 'google-trends-agent', 'justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:18:57` anomaly held (ANOM): none
- `11:18:57` fuse: {"checked_at": "2026-12-13T11:07:37.756788+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.62, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 0.25], ["justhodl-signal-scorecard", 0.16], ["justhodl-cycle-features", 0.05], ["justhodl-snb", 0.05], ["justhodl-apac-leadlag", 0.04], ["justhodl-sdmx-walker", 0.03], ["justhodl-episode-reference", 0.01], ["justhodl-taiwan-revenue", 0.01]]}
- `11:18:57` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 22 functions ran, fleet $0.62/day; month-to-date top: justhodl-symdir $7.62, justhodl-polygon-bank $2.57, justhodl-eia-bank $1.78"], "mode": "enforce", "mtd": 84.22, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.16, "brake_at": 514.93, "budget_forecast": 253.448, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 18.54, "freeze_at": 554.93, "freeze_line_floored": false, "frozen_eom": 119.29, "lag_buffer": 7.16, "mtd": 84.22, "projected_eom": 224.2, "reserve": 45.07, "residual_source": "min7", "residual_usd_day": 1.51, "sources": {"budget_act
- `11:18:57` cadence sentinel: {"checked": 891, "checked_at": "2026-12-13T00:07:37.710919+00:00", "day": "2026-12-13", "errors": [], "violators": []} | fixed entries: 0
- `11:18:57` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2}, "month": "2026-12", "suspects": {}}
- `11:18:57` meter: {"active": 22, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:18:57` storage: day 2026-12-12 | versioning None | warn_days None | trip_days None
- `11:18:57` storage last assessment: {"day": "2026-12-11", "delta_gb": 8.72, "delta_objects": 82102, "delta_pct": 0.61, "gb": 1427.791, "level": null, "objects": 12095368, "prev": "2026-12-10", "prev_gb": 1419.073, "reason": "growth +8.7 GB (+0.6%), +82102 objects over 2026-12-11"}
- `11:18:57` S3 line, last 10 days: 2026-12-02 $4.50, 2026-12-03 $4.36, 2026-12-04 $3.81, 2026-12-05 $3.60, 2026-12-06 $3.43, 2026-12-07 $3.73, 2026-12-08 $4.24, 2026-12-09 $4.83, 2026-12-10 $5.05, 2026-12-11 $6.25  (Dec 2-5 at the Dec 7 run: $4.50 / $4.36 / $3.81 / $3.60)
- `11:18:57` ⚠ S3 line $6.25 on 2026-12-11 - above the $6 line; a daily rewriter or a session's bank fills; Khalid's call
- `11:18:57` service spend 2026-12-07: total $7.11 | Amazon Simple Storage Service $3.73, AWS Lambda $2.59, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, AWS Cost Explorer $0.09, Amazon DynamoDB $0.09
- `11:18:57` service spend 2026-12-08: total $7.22 | Amazon Simple Storage Service $4.24, AWS Lambda $2.20, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:18:57` service spend 2026-12-09: total $7.46 | Amazon Simple Storage Service $4.83, AWS Lambda $1.86, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:18:57` service spend 2026-12-10: total $8.09 | Amazon Simple Storage Service $5.05, AWS Lambda $2.26, AmazonCloudWatch $0.34, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09
- `11:18:57` service spend 2026-12-11: total $9.90 | Amazon Simple Storage Service $6.25, AWS Lambda $2.33, Amazon DynamoDB $0.55, AmazonCloudWatch $0.38, AWS Secrets Manager $0.12, AWS Cost Explorer $0.11
- `11:18:57` ⚠ openbb-websocket-handler has 2 anomaly holds this month - the third becomes a CAP (manual release only)
- `11:18:57` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:57` storage_selftest live days: {"2026-12-07": {"gb": 1402.641, "objects": 11780141}, "2026-12-08": {"gb": 1408.205, "objects": 11879887}, "2026-12-09": {"gb": 1412.898, "objects": 11942514}, "2026-12-10": {"gb": 1419.073, "objects": 12013266}, "2026-12-11": {"gb": 1427.791, "objects": 12095368}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:58` engine cap $50.0/month | overrides {} | held [['ecb-data-daily-updater', None, '2026-12-11T04:38:53.552838+00:00'], ['google-trends-agent', None, '2026-12-11T04:38:51.910946+00:00'], ['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:58` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:18:58` month-to-date top 25: symdir $7.62, polygon-bank $2.58, eia-bank $1.78, outcome-checker $1.11, data-census $1.00, signal-genealogy $0.67, fmp-walker $0.55, feed-catalog $0.50, katlin $0.38, thesis-engine $0.38, bank-histories $0.36, wl-engines $0.33, worldbank-full $0.32, institutions $0.32, tradingview $0.30, fmp-bank $0.29, bank-factors $0.27, research-backtest $0.26, flow-lookthrough $0.25, finra-full $0.24
## C. governor event records since ops 7317 (2026-12-07 11:14 UTC) and the relay marker

- `11:18:58` event records since the Dec 7 run: 8 | kinds {'operator-hold': 3, 'anomaly': 2, 'anomaly-release': 3} | newest spend-governor/events/20261213T050737.964507Z-anomaly-release.json
- `11:18:58`   20261211T043851.910946Z-operator-hold.json
- `11:18:58`   20261211T043853.552838Z-operator-hold.json
- `11:18:58`   20261211T043855.058570Z-operator-hold.json
- `11:18:58`   20261211T220737.735303Z-anomaly.json
- `11:18:58`   20261211T225116.069277Z-anomaly-release.json
- `11:18:58`   20261212T230737.744018Z-anomaly.json
- `11:18:58`   20261213T050115.502980Z-anomaly-release.json
- `11:18:58`   20261213T050737.964507Z-anomaly-release.json
- `11:18:58` non-service records: {'operator-hold': 3, 'anomaly': 2, 'anomaly-release': 3} - GitHub relayed them as #180-#185 (operator-hold x3, anomaly x2, anomaly-release x1 expected; a kind beyond those is new)
- `11:18:59` relay marker 10.8 h old: 3 relayed keys | {"last_key": "***.744018Z-anomaly.json", "updated": "2026-12-13T00:30:01.119508Z", "issues_opened": 1}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:59` manifest 2026-12-13T05:47:39.085430+00:00 (engine-manifest.v3): 842 engines with data/ keys of 980 listed, 1545 declared data/ keys
- `11:19:03` outputs by tier: {'FRESH': 1126, 'STALE': 219, 'DEAD': 176, 'MISSING': 24} (Mon Dec 7, ops 7317: fresh 1031, stale 239, dead 151, missing 24 of 1,445 with 815 engines; Sun Dec 6: 1016 / 242 / 150 / 24 - a Sunday 11 UTC should sit near Dec 6's)
- `11:19:03` SILENT engines - ALL outputs 54 h - 7 d old (Sun Dec 6: 33, all weekly): 29
- `11:19:03`   bagger-engine: 1 output(s) 167-167 h
- `11:19:03`   strategy-portfolio: 1 output(s) 167-167 h
- `11:19:03`   hiring-velocity: 1 output(s) 167-167 h
- `11:19:03`   provider-window-sentinel: 1 output(s) 165-165 h
- `11:19:03`   ma-target-predictor: 1 output(s) 165-165 h
- `11:19:03`   weekly-ai-review: 1 output(s) 165-165 h
- `11:19:03`   meta-improver: 1 output(s) 157-157 h
- `11:19:03`   signal-halflife: 2 output(s) 149-149 h
- `11:19:03`   fabrication-weekly: 1 output(s) 149-149 h
- `11:19:03`   playbook-engine: 2 output(s) 148-148 h
- `11:19:03`   13f-clone-alpha: 1 output(s) 147-147 h
- `11:19:03`   sec-bulk: 1 output(s) 146-146 h
- `11:19:03`   bis-crossborder: 1 output(s) 145-145 h
- `11:19:03`   seasonality: 1 output(s) 144-144 h
- `11:19:03`   smart-money-13f: 1 output(s) 144-144 h
- `11:19:03`   imf-full: 2 output(s) 144-144 h
- `11:19:03`   buyback-scanner: 1 output(s) 143-143 h
- `11:19:03`   index-inclusion: 1 output(s) 142-142 h
- `11:19:03`   whales: 1 output(s) 142-142 h
- `11:19:03`   dealer-gex: 2 output(s) 135-135 h
- `11:19:03`   methodology-scout: 3 output(s) 129-129 h
- `11:19:03`   nyfed-dealer-survey: 1 output(s) 115-115 h
- `11:19:03`   inventory-drawdown: 1 output(s) 108-108 h
- `11:19:03`   asset-discovery: 1 output(s) 70-70 h
- `11:19:03`   brain-compiler: 1 output(s) 70-70 h
- `11:19:03`   macro-nowcast: 1 output(s) 65-65 h
- `11:19:03`   polygon-options-flow: 2 output(s) 64-64 h
- `11:19:03`   proven-alpha: 1 output(s) 61-61 h
- `11:19:03`   stock-xray: 1 output(s) 59-59 h
- `11:19:03` engines with at least one output < 30 h: 670 of 842 (Sun Dec 6: 633 of 809; Mon Dec 7: 645 of 815)
- `11:19:03` DEAD outputs (>= 7 d), oldest first, 176 total (Dec 7: 151; known: cryptoquant-onchain / cq-feed on HTTP 402, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, imf-full manifest):
- `11:19:03`   data/feedback-summary.json: 5351 h (222.9 d)
- `11:19:03`   data/user-watchlist.json: 5276 h (219.8 d)
- `11:19:03`   data/user-trades-stats.json: 5276 h (219.8 d)
- `11:19:03`   data/user-trades.json: 5276 h (219.8 d)
- `11:19:03`   data/carry-surface/alert-history.json: 4603 h (191.8 d)
- `11:19:03`   data/_alerts/convergence-radar-alerted.json: 4430 h (184.6 d)
- `11:19:03`   data/quiver-congress-cache.json: 4101 h (170.9 d)
- `11:19:03`   data/_cache/chokepoint-irreplaceability.json: 3932 h (163.8 d)
- `11:19:03`   data/ka-config.json: 3647 h (152.0 d)
- `11:19:03`   data/khalid-config.json: 3647 h (152.0 d)
- `11:19:03`   data/_state/fleet-integrity-baseline.json: 3213 h (133.9 d)
- `11:19:03`   data/ecb-confidence.json: 3184 h (132.7 d)
- `11:19:03`   data/audit/inventory.json: 3134 h (130.6 d)
- `11:19:03`   data/calibration-snapshot.json: 3134 h (130.6 d)
- `11:19:03`   data/asymmetric-scorer.json: 3134 h (130.6 d)
- `11:19:03`   data/a2a/decisions.json: 3133 h (130.5 d)
- `11:19:03`   data/a2a/patches.json: 3128 h (130.3 d)
- `11:19:03`   data/a2a/cli-sessions.json: 3112 h (129.7 d)
- `11:19:03`   data/_alerts/macro-frontrun-sniffer-alert-state.json: 3106 h (129.4 d)
- `11:19:03`   data/macro-frontrun-sniffer-history.json: 3106 h (129.4 d)
- `11:19:03`   data/_state/d1-classification-cache.json: 3102 h (129.3 d)
- `11:19:03`   data/_state/d1-scan-cursor.json: 3102 h (129.3 d)
- `11:19:03`   data/audit/approvals.json: 3100 h (129.2 d)
- `11:19:03`   data/_alerts/frontrun-sniffer-alert-state.json: 3094 h (128.9 d)
- `11:19:03`   data/frontrun-sniffer-history.json: 3094 h (128.9 d)
- `11:19:03`   data/auction-crisis-alert-state.json: 3093 h (128.9 d)
- `11:19:03`   data/divergence-interpreted-state.json: 3091 h (128.8 d)
- `11:19:03`   data/a2a/threads/0805201645.json: 3088 h (128.7 d)
- `11:19:03`   data/a2a/registry.json: 3069 h (127.9 d)
- `11:19:03`   data/a2a/tasks.json: 3069 h (127.9 d)
- `11:19:03`   data/a2a/stalled.json: 3067 h (127.8 d)
- `11:19:03`   data/_state/fred-categories.json: 3011 h (125.5 d)
- `11:19:03`   data/activist-13d.json: 2989 h (124.6 d)
- `11:19:03`   data/warm/oecd/flow-triplets.json.gz: 2984 h (124.3 d)
- `11:19:03`   data/warm/portwatch/layer-choice.json: 2965 h (123.5 d)
- `11:19:03`   data/warm/archived-fred/_index.json: 2888 h (120.3 d)
- `11:19:03`   data/tv-bars-status.json: 2879 h (120.0 d)
- `11:19:03`   data/warm/tv-bars/_index.json: 2879 h (120.0 d)
- `11:19:03`   data/warm/tv-bars/_state.json: 2879 h (120.0 d)
- `11:19:03`   data/warm/nyfed-research/_manifest.json: 2850 h (118.7 d)
- `11:19:03`   data/providers/tape/cvd-daily.json: 2816 h (117.4 d)
- `11:19:03`   data/providers/finra/shortvol.json: 2816 h (117.4 d)
- `11:19:03`   data/tape-truth.json: 2816 h (117.4 d)
- `11:19:03`   data/industry-case.json: 2815 h (117.3 d)
- `11:19:03`   data/floor-audit/config.json: 2769 h (115.4 d)
- `11:19:03`   data/warm/worldbank-full/catalog.json.gz: 2674 h (111.4 d)
- `11:19:03`   data/tv-watchlists.json: 2656 h (110.7 d)
- `11:19:03`   data/warm/gdelt-full/_state/v1-queue.json.gz: 2647 h (110.3 d)
- `11:19:03`   data/tv-sources.json: 2639 h (110.0 d)
- `11:19:03`   data/macro-frontrun-sniffer.json: 2290 h (95.4 d)
- `11:19:03`   data/frontrun-sniffer.json: 2290 h (95.4 d)
- `11:19:03`   data/crypto-funding.json: 2287 h (95.3 d)
- `11:19:03`   data/portfolio-manager-brief.json: 2284 h (95.2 d)
- `11:19:03`   data/wealth-plan-snapshot.json: 2278 h (94.9 d)
- `11:19:03`   data/alert-history.json: 2275 h (94.8 d)
- `11:19:03`   data/fomc-calibration.json: 2150 h (89.6 d)
- `11:19:03`   data/history/lev-etf-tilt.json: 2083 h (86.8 d)
- `11:19:03`   data/config/nyfed-pd-spec.json: 2081 h (86.7 d)
- `11:19:03`   data/providers/h41/WLRRAFOIAL.json: 2066 h (86.1 d)
- `11:19:03`   data/composite-snapshots.json: 2064 h (86.0 d)
- `11:19:03` outputs that crossed the 7-day line since the Dec 7 run (7-13 d old): 34
- `11:19:03`   data/equity-ftd.json: 12.8 d
- `11:19:03`   data/equity-risk-premium.json: 12.5 d
- `11:19:03`   data/fund-owners.json: 12.5 d
- `11:19:03`   data/fund-owners/funds.json: 12.5 d
- `11:19:03`   data/fund-owners/stocks.json: 12.5 d
- `11:19:03`   data/warm/fund-owners/_state/state.json.gz: 12.5 d
- `11:19:03`   data/_state/fundamental-census-cursor.json: 12.2 d
- `11:19:03`   data/fundamental-census-history.json: 12.2 d
- `11:19:03`   data/fundamental-census-matrix.json: 12.2 d
- `11:19:03`   data/fundamental-census.json: 12.2 d
- `11:19:03`   data/warroom-replay.json: 12.2 d
- `11:19:03`   data/warroom-weights.json: 12.2 d
- `11:19:03`   data/canary-record.json: 12.2 d
- `11:19:03`   data/brain-history.json: 12.1 d
- `11:19:03`   data/brain.json: 12.1 d
- `11:19:03`   data/brain-constitution.json: 12.1 d
- `11:19:03`   data/world-data/index.json: 11.3 d
- `11:19:03`   data/world-data/list.json: 11.3 d
- `11:19:03`   data/world-data/_state/converted.json.gz: 11.3 d
- `11:19:03`   data/etf-census-matrix.json: 11.2 d
- `11:19:03`   data/etf-census.json: 11.2 d
- `11:19:03`   data/fi-census-matrix.json: 11.2 d
- `11:19:03`   data/fi-census.json: 11.2 d
- `11:19:03`   data/history/btc-price-cm.json: 10.6 d
- `11:19:03`   data/history/eth-price-cm.json: 10.6 d
- `11:19:03`   data/credit-before-equity-evidence.json: 10.5 d
- `11:19:03`   data/credit-before-equity-history.json: 10.5 d
- `11:19:03`   data/cq-feed.json: 10.0 d
- `11:19:03`   data/cq-catalog.json: 10.0 d
- `11:19:03`   data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json: 9.2 d
- `11:19:03`   data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json: 9.2 d
- `11:19:03`   data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json: 9.2 d
- `11:19:03`   data/13f-security-master.json: 7.8 d
- `11:19:03`   data/factor-data-cache.json: 7.2 d
- `11:19:03` MISSING declared outputs (24): data/_state/signal-alpha-map.json, data/_telegram-chat.json, data/_tmp/trend-reversal-partial.json, data/activist-radar.json, data/biotech-catalysts.json, data/earnings-transcripts.json, data/engine-robustness.json, data/ipo-calendar.json, data/kill-switch-state.json, data/prediction-markets.json, data/regsho-threshold.json, data/retail-attention.json, data/sentiment-surveys.json, data/signal-genealogy-research/cache/current.json, data/symbology/bond-cusips.json, data/symdir/wb-indicators.json.gz, data/transcripts-index.json, data/tv-descriptions.json, data/usaspending-contracts.json, data/uspto-patents.json, data/warm/asia-trade/kr/403Y001__exports-imports.json.gz, data/warm/asia-trade/kr/901Y009__industrial-production.json.gz, data/warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz, data/warm/blackswan/vn_VNINDEX.json
## E. fleet-error-monitor record + FMP walker / bank hold flags

- `11:19:04` data/_fleet-monitor.json 8.8 h old: version 1.3.0 | at 2026-12-13T02:29:56.735507+00:00 | 2 finding(s)
- `11:19:04`   {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 11, "errors": 0, "throttles": 16, "error_rate_pct": 0.0}
- `11:19:04`   {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3013, "inflight": 0, "total": 3013}}
- `11:19:04` data/warm/fmp/manifest.json 11.7 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
- `11:19:04` data/warm/fmp-bank/manifest.json 11.9 h old: {"key_status": "ok", "bandwidth_hold_until": null, "bandwidth_note": null}
## F. summary

- `11:19:04` anomaly_held: 0
- `11:19:04` anomaly_holds_month: {"justhodl-symdir": 1, "justhodl-tv-bars": 1, "openbb-websocket-handler": 2}
- `11:19:04` baseline_usd_day: 7.16
- `11:19:04` budget_actual: 84.223
- `11:19:04` budget_forecast: 253.448
- `11:19:04` cap: 600.0
- `11:19:04` capped: 5
- `11:19:04` engines_fresh: 670
- `11:19:04` engines_missed_two_slots: 29
- `11:19:04` event_kinds: {"operator-hold": 3, "anomaly": 2, "anomaly-release": 3}
- `11:19:04` events_since_7317: 8
- `11:19:04` held_total: 5
- `11:19:04` meter_top: symdir $7.62; polygon-bank $2.58; eia-bank $1.78; outcome-checker $1.11; data-census $1.00; signal-genealogy $0.67
- `11:19:04` mode: enforce
- `11:19:04` monitor_findings: 2
- `11:19:04` mtd: 84.22
- `11:19:04` newly_dead: 34
- `11:19:04` out_dead: 176
- `11:19:04` out_fresh: 1126
- `11:19:04` out_missing: 24
- `11:19:04` out_stale: 219
- `11:19:04` outputs: 1545
- `11:19:04` projected_eom: 224.14
- `11:19:04` relay_marker_age_h: 10.8
- `11:19:04` s3_usd_recent: 2026-12-07 3.73; 2026-12-08 4.24; 2026-12-09 4.83; 2026-12-10 5.05; 2026-12-11 6.25
- `11:19:04` stage: NORMAL
- `11:19:04` stage_since: 2026-12-01T00:07:37.791633+00:00
- `11:19:04` storage_day: 2026-12-12
- `11:19:04` storage_last_gb: 1427.791
- `11:19:04` storage_last_level: None
- `11:19:04` storage_live_partial_days: none
- `11:19:04` version: 1.6.1
- `11:19:04` versioning: None
- `11:19:04` ✅ daily health status read; nothing changed (stage NORMAL, MTD $84.223, forecast $253.448, CAP 5, ANOM 0, fresh outputs 1126 of 1545)

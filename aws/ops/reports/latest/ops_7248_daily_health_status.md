# ops 7248 - daily health status 2026-12-06 (governor status + caps + events since ops 7197, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control, the statement-source-refresh journals of the Dec 4 / Dec 5 red runs; Sunday, day 6 of December, three days since the last run; read-only)

**Status:** success  
**Duration:** 13.1s  
**Finished:** 2026-12-06T11:18:17+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | baseline_usd_day | bottom_age_h | breadth-thrust_age_h | budget_actual | budget_forecast | buyback-scanner_age_h | cadence-manifest_age_h | campaign-scan_age_h | canary-grid_age_h | canary-warroom_age_h | cap | capital-inflows-countries_age_h | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-all-cache_age_h | cftc-deep-view_age_h | ciss-dollar-shortage_age_h | ciss-sovereign-history_age_h | ciss-sovereign-world_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | compound-signals_age_h | corp-bonds_age_h | corporate-actions-index_age_h | corporate-actions__state_age_h | cot-desk_age_h | cot-desk_state_age_h | cot-extremes_age_h | cot-feed_age_h | country-risk-premiums_age_h | cq-feed_age_h | credit-before-equity-funds_age_h | credit-before-equity_age_h | credit_credit-before-equity-history_age_h | crisis-canaries_age_h | crypto-cot_age_h | cryptoquant-onchain_age_h | delta_objects | dollar-desk_age_h | dollar-desk_state_age_h | dollar-radar_age_h | engines_fresh | engines_missed_two_slots | equity-risk-premium_age_h | etf-flows_age_h | etf-true-flows_age_h | etf-universe_age_h | etf-universe_funds_age_h | eva-spread_age_h | events_since_7197 | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | gf-value_age_h | global-flow-map_age_h | global-markets-desk_age_h | global-markets_age_h | global-markets_state_age_h | global-sovereign-history_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | index-inclusion_age_h | industry-benchmarks_age_h | insider-trades_age_h | institutions_age_h | institutions_managers_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | options-flow-scanner_age_h | out_dead | out_fresh | out_missing | out_stale | outputs | portfolio_risk_age_h | portfolio_snapshot_age_h | projected_eom | providers_mof_weekly-securities_age_h | regime-map-prev_age_h | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-cik-ticker-map_age_h | sec-fund-holdings_age_h | sec-money-funds_age_h | ssr_47440921377_http | ssr_47440921377_status | ssr_47577128092_http | ssr_47577128092_status | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength-wide_age_h | strength_age_h | trade-map_age_h | version | versioning | warm_13f-harvest_manifest_age_h | warm_bis_xru_latest-summary_age_h | warm_cftc_history_manifest_age_h | warm_damodaran_manifest_age_h | warm_etf-bank_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_imf-full_manifest_age_h | warm_institutions__state_state.gz_age_h | warm_massive-standin__index_actions-manifest_age_h | warm_massive-standin__index_reference-manifest_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-datasets_manifest_age_h | warm_sec-ratios_manifest_age_h | warm_us-eod_manifest_age_h | warroom-history_age_h | whales_age_h | world-index_age_h | world-list_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 486.2 | 18.7 | 3.3 | 0 | 6.77 | 31.5 | 13.5 | 32.214 | 207.882 | 143.3 | 58.8 | 7.2 | 19.8 | 14.5 | 600.0 | 159.6 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 31.3 | 13.3 | 13.1 | 4.0 | 4.0 | 4.0 | 4.0 | 4.1 | 134.0 | 38.0 | 39.0 | 4.6 | 4.6 | 13.1 | 13.1 | 13.1 | 13.2 | 186.2 | 72.4 | 12.7 | 12.7 | 12.7 | 21.8 | 13.3 | 278.2 | 82440 | 11.4 | 11.4 | 16.0 | 633 | 33 | 132.0 | 23.7 | 19.4 | 23.0 | 23.0 | 10.5 | 2 | 436.3 | 8.8 | clear | clear | 13.3 | 35.6 | 11.5 | 11.5 | 11.5 | 17.0 | 17.0 | 3 | 350.2 | 142.3 | 186.2 | 14.1 | 11.8 | 11.8 | 7.5 | symdir $1.04; polygon-bank $0.99; eia-bank $0.65; feed-catalog $0.50; data-census $0.38; worldbank-full $0.32 | enforce | 8.8 | None | 32.21 | 3 | 13.2 | 150 | 1016 | 24 | 242 | 1432 | 11.6 | 1212.6 | 211.79 | 73.3 | 14.3 | 14.3 | 50.6 | 37.7 | 8.8 | 13.4 | 4.0 | 2026-12-01 4.16; 2026-12-02 4.50; 2026-12-03 4.36; 2026-12-04 3.81 | 95.1 | 12.5 | 12.5 | {"429": 3} | failed/0 captures/3 errors | {"429": 3} | failed/1332 captures/3 errors | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 7.2 | 2026-12-05 | 1382.185 | None | none | 7.6 | 7.6 | 22.1 | 1.6.1 | None | 1.9 | 13.7 | 13.6 | 12.0 | 23.5 | 8.3 | 8.1 | 311.9 | 11.8 | 7.6 | 6.9 | 8.1 | 12.5 | 4.1 | 8.6 | 14.5 | 142.1 | 102.6 | 102.6 |

## Log
## A. governor status

- `11:18:05` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:05` cap $600.0 (budget) | budget limit $600.0 actual $32.214 forecast $207.882
- `11:18:05` thresholds: {"baseline_usd_day": 6.77, "brake_at": 536.41, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 25.53, "freeze_at": 576.41, "freeze_line_floored": false, "frozen_eom": 45.8, "lag_buffer": 6.77, "mtd": 32.21, "projected_eom": 211.79, "reserve": 23.59, "residual_usd_day": 0.27, "sources": {"budget_actual": 32.214, "ce_mtd": 30.3776}}
- `11:18:05` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:18:05` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:18:05` anomaly held (ANOM): none
- `11:18:05` fuse: {"checked_at": "2026-12-06T10:07:37.742587+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.64, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-katlin", 1.68], ["justhodl-fortress", 0.72], ["justhodl-stock-screener", 0.1], ["justhodl-signal-harvester", 0.05], ["justhodl-fundamental-graphs", 0.02], ["justhodl-backend-agent", 0.01], ["justhodl-a2a-bus", 0.01], ["justhodl-cost-anomaly", 0.01]]}
- `11:18:05` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 20 functions ran, fleet $0.62/day; month-to-date top: justhodl-symdir $1.04, justhodl-polygon-bank $0.99, justhodl-eia-bank $0.65"], "mode": "enforce", "mtd": 30.38, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 6.77, "brake_at": 536.41, "budget_forecast": 206.586, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 25.54, "freeze_at": 576.41, "freeze_line_floored": false, "frozen_eom": 43.97, "lag_buffer": 6.77, "mtd": 30.38, "projected_eom": 210.01, "reserve": 23.59, "residual_source": "min7", "residual_usd_day": 0.27, "sources": {"budget_act
- `11:18:05` cadence sentinel: {"checked": 858, "checked_at": "2026-12-06T00:07:38.050410+00:00", "day": "2026-12-06", "errors": [], "violators": []} | fixed entries: 0
- `11:18:05` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"openbb-websocket-handler": 1}, "month": "2026-12", "suspects": {}}
- `11:18:05` meter: {"active": 20, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:18:05` storage: day 2026-12-05 | versioning None | warn_days None | trip_days None
- `11:18:05` storage last assessment: {"day": "2026-12-04", "delta_gb": 7.74, "delta_objects": 82440, "delta_pct": 0.56, "gb": 1382.185, "level": null, "objects": 11570524, "prev": "2026-12-03", "prev_gb": 1374.443, "reason": "growth +7.7 GB (+0.6%), +82440 objects over 2026-12-04"}
- `11:18:05` S3 $/day (storage.s3_usd): {"2026-11-21": 6.1709, "2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545, "2026-11-28": 4.2918, "2026-11-29": 4.2868, "2026-11-30": 7.0457, "2026-12-01": 4.1562, "2026-12-02": 4.4959, "2026-12-03": 4.357, "2026-12-04": 3.811}
- `11:18:05` S3 line, last 8 days: 2026-11-27 $4.35, 2026-11-28 $4.29, 2026-11-29 $4.29, 2026-11-30 $7.05, 2026-12-01 $4.16, 2026-12-02 $4.50, 2026-12-03 $4.36, 2026-12-04 $3.81  (Nov 30 $7.05 and Dec 1 $4.16 at the Dec 3 run; Dec 2-3 were session days, Dec 4-5 quiet - a $6+ day on Dec 4 or 5 WITHOUT a session means a daily rewriter is back)
- `11:18:05` service spend 2026-11-29: total $7.06 | Amazon Simple Storage Service $4.29, AWS Lambda $1.92, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:05` service spend 2026-11-30: total $10.01 | Amazon Simple Storage Service $7.05, AWS Lambda $2.09, AmazonCloudWatch $0.42, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:18:05` service spend 2026-12-01: total $8.90 | Amazon Simple Storage Service $4.16, AWS Business Support+ $2.46, Amazon Route 53 $1.50, AmazonCloudWatch $0.29, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12
- `11:18:05` service spend 2026-12-02: total $5.29 | Amazon Simple Storage Service $4.50, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:05` service spend 2026-12-03: total $5.21 | Amazon Simple Storage Service $4.36, AmazonCloudWatch $0.34, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:05` service spend 2026-12-04: total $6.18 | Amazon Simple Storage Service $3.81, AWS Lambda $1.61, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:18:05` storage fuse advanced: day 2026-12-05 (was 2026-12-02 at the Dec 3 run)
- `11:18:05` object delta for 2026-12-04: +82440 (Nov 28 - Dec 1: +73,742 / +79,082 / +110,052 / +193,544 / +97,252 - the +100k days were session days; Dec 2-3 carried the corporate-actions / shelf / ratios / dealer-fails sessions, Dec 4-5 had no session)
- `11:18:06` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:06` storage_selftest live days: {"2026-11-30": {"gb": 1342.084, "objects": 11145695}, "2026-12-01": {"gb": 1351.614, "objects": 11242947}, "2026-12-02": {"gb": 1363.142, "objects": 11393278}, "2026-12-03": {"gb": 1374.443, "objects": 11488084}, "2026-12-04": {"gb": 1382.185, "objects": 11570524}}
- `11:18:06` storage_selftest live partial: {}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:06` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:06` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:18:06` month-to-date top 25: symdir $1.04, polygon-bank $0.99, eia-bank $0.65, feed-catalog $0.50, data-census $0.38, worldbank-full $0.32, signal-genealogy $0.28, research-backtest $0.26, fmp-walker $0.22, katlin $0.21, thesis-engine $0.19, outcome-checker $0.18, causality-scanner $0.18, wl-engines $0.17, bank-histories $0.16, institutions $0.15, bottom $0.13, tradingview $0.13, bank-factors $0.13, fmp-bank $0.12
## C. governor event records since ops 7197 (2026-12-03 11:16 UTC) and the relay marker

- `11:18:06` event records since the Dec 3 run: 2 | kinds {'.801434Z-anomaly': 1, '.749638Z-anomaly-release': 1} | newest spend-governor/events/20261203T230737.749638Z-anomaly-release.json (expected: anomaly 20261203T160737 + anomaly-release 20261203T230737 for openbb-websocket-handler, relayed as #176 / #177; anything else is new)
- `11:18:06` the 2 record(s) are the openbb-websocket-handler anomaly hold + release (#176 / #177) and/or service-spend notices - informational
- `11:18:06` relay marker 50.6 h old: 3 relayed keys | {"last_key": "***.749638Z-anomaly-release.json", "updated": "2026-12-04T08:40:54.879750Z", "issues_opened": 2}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:06` manifest 2026-12-04T00:35:38.720211+00:00: 809 engines, 1432 declared data/ keys
- `11:18:10` outputs by tier: {'DEAD': 150, 'FRESH': 1016, 'STALE': 242, 'MISSING': 24} (Thu Dec 3, ops 7197: fresh 1152, stale 97, dead 151, missing 26 of 1,426 with 807 engines; a Sunday 11 UTC reads more stale: the weekly set + Saturday)
- `11:18:10` SILENT engines - ALL outputs 54 h - 7 d old (Thu Dec 3: 38; Mon Nov 30: 91 after a weekend; a Sunday should read 60-110): 33
- `11:18:10`   bagger-engine: 1 output(s) 167-167 h
- `11:18:10`   strategy-portfolio: 1 output(s) 167-167 h
- `11:18:10`   hiring-velocity: 1 output(s) 167-167 h
- `11:18:10`   provider-window-sentinel: 1 output(s) 165-165 h
- `11:18:10`   ma-target-predictor: 1 output(s) 165-165 h
- `11:18:10`   weekly-ai-review: 1 output(s) 165-165 h
- `11:18:10`   capital-inflows-countries: 1 output(s) 160-160 h
- `11:18:10`   meta-improver: 1 output(s) 157-157 h
- `11:18:10`   signal-halflife: 2 output(s) 149-149 h
- `11:18:10`   fabrication-weekly: 1 output(s) 149-149 h
- `11:18:10`   playbook-engine: 2 output(s) 148-148 h
- `11:18:10`   13f-clone-alpha: 1 output(s) 147-147 h
- `11:18:10`   sec-bulk: 1 output(s) 146-146 h
- `11:18:10`   bis-crossborder: 1 output(s) 145-145 h
- `11:18:10`   seasonality: 1 output(s) 144-144 h
- `11:18:10`   smart-money-13f: 1 output(s) 144-144 h
- `11:18:10`   buyback-scanner: 1 output(s) 143-143 h
- `11:18:10`   index-inclusion: 1 output(s) 142-142 h
- `11:18:10`   whales: 1 output(s) 142-142 h
- `11:18:10`   equity-ftd: 1 output(s) 140-140 h
- `11:18:10`   fund-owners: 4 output(s) 131-131 h
- `11:18:10`   methodology-scout: 3 output(s) 129-129 h
- `11:18:10`   fundamental-census: 4 output(s) 125-125 h
- `11:18:10`   warroom-weights: 3 output(s) 124-124 h
- `11:18:10`   brain-sync: 3 output(s) 122-122 h
- `11:18:10`   nyfed-dealer-survey: 1 output(s) 115-115 h
- `11:18:10`   inventory-drawdown: 1 output(s) 108-108 h
- `11:18:10`   world-data: 3 output(s) 103-103 h
- `11:18:10`   etf-census: 2 output(s) 101-101 h
- `11:18:10`   fi-census: 2 output(s) 100-100 h
- `11:18:10`   cq-feed: 2 output(s) 72-72 h
- `11:18:10`   stock-xray: 1 output(s) 59-59 h
- `11:18:10`   gdelt-sentiment: 1 output(s) 56-56 h
- `11:18:10` engines with at least one output < 30 h: 633 of 809 (Thu Dec 3: 711 of 807; Mon Nov 30: 637 of 797)
- `11:18:10` STALE 30h-7d (242), youngest 40: warm/katlin/splits.json 31h, cds-desk.json 31h, warm/cds/bank.json.gz 31h, cds-desk-tape.json 31h, cds-desk-history.json 31h, warm/ecb-sup/_last-check.json 31h, warm/ecb-sup/state.json 31h, bottom.json 31h, capitulation-desk.json 31h, fortress.json 32h, dark-pool-weekly.json 32h, dark-pool-weekly/stocks.json 32h, warm/dark-pool-weekly/_state/state.json.gz 32h, finra-short.json 34h, forced-selling-bounce.json 35h, sector-capital-fusion.json 36h, global-flow-desk.json 36h, resilience.json 36h, warm/treasury-par/curve.json.gz 36h, treasury-rehypo-history.json 36h, treasury-rehypo-long.json 36h, treasury-rehypo.json 36h, bond-trace.json 36h, finra-aggregate-history-v1.json 36h, trace-bond-prints.json 36h, cycle-clock.json 36h, desk-returns.json 36h, history/institutional-footprint.json 36h, institutional-footprint.json 36h, crisis-knowledge-base.json 36h, vix-curve-history.json 36h, vix-curve.json 36h, crypto-emergence.json 36h, scarcity-radar.json 37h, cross-asset-rv-history.json 37h, cross-asset-rv.json 37h, historical-analogs.json 37h, event-study.json 37h, insider-aggregate.json 37h, earnings-confluence.json 37h
- `11:18:10` DEAD >=7d (150); crossed the line since the Dec 3 run (3): industry-benchmarks.json 186h<-justhodl-damodaran, country-risk-premiums.json 186h<-justhodl-damodaran, symdir/fred-titles.json 211h<-justhodl-symdir
- `11:18:10` ⚠ 3 declared output(s) crossed the 7-day line since the Dec 3 run (Dec 3 crossed: none; the standing dead set is cryptoquant, imf-full, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot): industry-benchmarks.json<-justhodl-damodaran, country-risk-premiums.json<-justhodl-damodaran, symdir/fred-titles.json<-justhodl-symdir
- `11:18:10` MISSING objects (24): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom
- `11:18:10` watched outputs (desks, banks, monitors):
- `11:18:10`   data/strength.json: 7.6 h old (4522602 B) -> FRESH
- `11:18:10`   data/strength-wide.json: 7.6 h old (2129255 B) -> FRESH
- `11:18:10`   data/leaders.json: 7.5 h old (3090936 B) -> FRESH
- `11:18:10`   data/bottom.json: 31.5 h old (2327124 B) -> STALE
- `11:18:10`   data/stock-volatility.json: 7.2 h old (2776758 B) -> FRESH
- `11:18:10`   data/campaign-scan.json: 7.2 h old (2443349 B) -> FRESH
- `11:18:10`   data/etf-true-flows.json: 19.4 h old (1103798 B) -> FRESH
- `11:18:10`   data/ici-flows.json: 350.2 h old (32177 B) -> DEAD
- `11:18:10`   data/13f-book.json: 18.7 h old (2438769 B) -> FRESH
- `11:18:10`   data/warm/polygon-full/eod/manifest.json: 8.1 h old (1456 B) -> FRESH
- `11:18:10`   data/warm/factor-book/manifest.json: 8.3 h old (20674 B) -> FRESH
- `11:18:10`   data/warm/history-book/manifest.json: 8.1 h old (12125 B) -> FRESH
- `11:18:10`   data/corporate-actions/_state.json: 4.6 h old (66 B) -> FRESH
- `11:18:10`   data/_freshness-monitor.json: 3.3 h old (1094079 B) -> FRESH
- `11:18:10`   _health/fleet.json: 8.8 h old (10765 B) -> FRESH
- `11:18:10`   _health/cadence-manifest.json: 58.8 h old (115373 B) -> STALE
- `11:18:10`   data/ciss-stress.json: 4.1 h old (4622664 B) -> FRESH
- `11:18:10`   data/ciss-sovereign.json: 4.0 h old (820917 B) -> FRESH
- `11:18:11`   data/ciss-sovereign-world.json: 4.0 h old (761325 B) -> FRESH
- `11:18:11`   data/ciss-dollar-shortage.json: 4.0 h old (1021687 B) -> FRESH
- `11:18:11`   data/ciss-sovereign-history.json: 4.0 h old (2335914 B) -> FRESH
- `11:18:11`   data/10kq-filings.json: 486.2 h old (6573546 B) -> DEAD
- `11:18:11`   data/insider-trades.json: 14.1 h old (2086066 B) -> FRESH
- `11:18:11`   data/regime-map.json: 14.3 h old (222882 B) -> FRESH
- `11:18:11`   data/regime-map-prev.json: 14.3 h old (27324 B) -> FRESH
- `11:18:11`   data/credit-before-equity.json: 12.7 h old (3217459 B) -> FRESH
- `11:18:11`   credit/credit-before-equity-history.json: 12.7 h old (133924 B) -> FRESH
- `11:18:11`   data/global-flow-map.json: 35.6 h old (190450 B) -> STALE
- `11:18:11`   data/etf-flows.json: 23.7 h old (91824 B) -> FRESH
- `11:18:11`   data/feed-catalog.json: 436.3 h old (20011493 B) -> DEAD
- `11:18:11`   data/sec-fund-holdings.json: 12.5 h old (55202 B) -> FRESH
- `11:18:11`   data/sec-money-funds.json: 12.5 h old (66339 B) -> FRESH
- `11:18:11`   data/warm/sec-datasets/manifest.json: 12.5 h old (201467 B) -> FRESH
- `11:18:11`   data/credit-before-equity-funds.json: 12.7 h old (6378510 B) -> FRESH
- `11:18:11`   data/corp-bonds.json: 39.0 h old (9112914 B) -> STALE
- `11:18:12`   data/breadth-thrust.json: 13.5 h old (9645 B) -> FRESH
- `11:18:12`   data/cds-desk.json: 31.3 h old (1443979 B) -> STALE
- `11:18:12`   data/providers/mof/weekly-securities.json: 73.3 h old (187666 B) -> STALE
- `11:18:12`   data/canary-warroom.json: 14.5 h old (188614 B) -> FRESH
- `11:18:12`   data/warroom-history.json: 14.5 h old (82690 B) -> FRESH
- `11:18:12`   data/canary-grid.json: 19.8 h old (30270 B) -> FRESH
- `11:18:12`   data/crisis-canaries.json: 21.8 h old (12882 B) -> FRESH
- `11:18:12`   data/country-risk-premiums.json: 186.2 h old (15825 B) -> DEAD
- `11:18:12`   data/equity-risk-premium.json: 132.0 h old (78928 B) -> STALE
- `11:18:12`   data/industry-benchmarks.json: 186.2 h old (213012 B) -> DEAD
- `11:18:12`   data/warm/damodaran/manifest.json: 12.0 h old (117414 B) -> FRESH
- `11:18:12`   data/eva-spread.json: 10.5 h old (146797 B) -> FRESH
- `11:18:12`   data/gf-value.json: 13.3 h old (492847 B) -> FRESH
- `11:18:12`   data/cot-desk.json: 13.1 h old (1684815 B) -> FRESH
- `11:18:12`   data/cot-feed.json: 13.2 h old (32860 B) -> FRESH
- `11:18:13`   data/crypto-cot.json: 13.3 h old (1468 B) -> FRESH
- `11:18:13`   data/cftc-deep-view.json: 13.1 h old (12079 B) -> FRESH
- `11:18:13`   data/cot-extremes.json: 13.1 h old (201 B) -> FRESH
- `11:18:13`   data/cftc-all-cache.json: 13.3 h old (99386 B) -> FRESH
- `11:18:13`   data/warm/cftc/history/manifest.json: 13.6 h old (65208 B) -> FRESH
- `11:18:13`   data/cot-desk/state.json: 13.1 h old (12406 B) -> FRESH
- `11:18:13`   data/global-markets.json: 11.5 h old (26029 B) -> FRESH
- `11:18:13`   data/global-markets-desk.json: 11.5 h old (512472 B) -> FRESH
- `11:18:13`   data/global-sovereign.json: 17.0 h old (35225 B) -> FRESH
- `11:18:13`   data/global-sovereign-history.json: 17.0 h old (13488 B) -> FRESH
- `11:18:13`   data/global-markets/state.json: 11.5 h old (3829 B) -> FRESH
- `11:18:13`   data/compound-history.json: 134.0 h old (80092 B) -> STALE
- `11:18:13`   data/compound-signals.json: 38.0 h old (1916794 B) -> STALE
- `11:18:13`   data/options-flow-scanner.json: 13.2 h old (18469177 B) -> FRESH
- `11:18:13`   data/dollar-desk.json: 11.4 h old (484909 B) -> FRESH
- `11:18:13`   data/dollar-desk/state.json: 11.4 h old (9636 B) -> FRESH
- `11:18:13`   data/dollar-radar.json: 16.0 h old (1043382 B) -> FRESH
- `11:18:13`   data/warm/bis/xru/latest-summary.json: 13.7 h old (460 B) -> FRESH
- `11:18:13`   data/capital-inflows-countries.json: 159.6 h old (338450 B) -> STALE
- `11:18:14`   data/trade-map.json: 22.1 h old (255926 B) -> FRESH
- `11:18:14`   data/world-data/index.json: 102.6 h old (5169 B) -> STALE
- `11:18:14`   data/world-data/list.json: 102.6 h old (443343 B) -> STALE
- `11:18:14`   data/warm/us-eod/manifest.json: 8.6 h old (1515 B) -> FRESH
- `11:18:14`   data/institutions.json: 11.8 h old (517621 B) -> FRESH
- `11:18:14`   data/institutions/managers.json: 11.8 h old (1529509 B) -> FRESH
- `11:18:14`   data/warm/institutions/_state/state.json.gz: 11.8 h old (276028 B) -> FRESH
- `11:18:14`   data/warm/etf-bank/manifest.json: 23.5 h old (2943 B) -> FRESH
- `11:18:14`   data/etf-universe.json: 23.0 h old (432612 B) -> FRESH
- `11:18:14`   data/etf-universe/funds.json: 23.0 h old (1447995 B) -> FRESH
- `11:18:14`   data/warm/13f-harvest/manifest.json: 1.9 h old (1517 B) -> FRESH
- `11:18:14`   data/ici-flows.json: 350.2 h old (32177 B) -> DEAD
- `11:18:14` ⚠   data/equity-research.json: missing
- `11:18:14`   data/warm/imf-full/manifest.json: 311.9 h old (462 B) -> DEAD
- `11:18:14`   data/buyback-scanner.json: 143.3 h old (76039 B) -> STALE
- `11:18:14`   data/index-inclusion.json: 142.3 h old (5563 B) -> STALE
- `11:18:14`   data/whales.json: 142.1 h old (735462 B) -> STALE
- `11:18:14`   portfolio/risk.json: 11.6 h old (44380 B) -> FRESH
- `11:18:14`   portfolio/snapshot.json: 1212.6 h old (641201 B) -> DEAD
- `11:18:14`   data/cryptoquant-onchain.json: 278.2 h old (200387 B) -> DEAD
- `11:18:15`   data/cq-feed.json: 72.4 h old (17139 B) -> STALE
- `11:18:15`   data/sec-cik-ticker-map.json: 95.1 h old (149624 B) -> STALE
- `11:18:15`   data/corporate-actions-index.json: 4.6 h old (1124461 B) -> FRESH
- `11:18:15`   data/warm/massive-standin/_index/actions-manifest.json: 7.6 h old (1039 B) -> FRESH
- `11:18:15`   data/warm/massive-standin/_index/reference-manifest.json: 6.9 h old (1426 B) -> FRESH
- `11:18:15`   data/warm/sec-ratios/manifest.json: 4.1 h old (4629 B) -> FRESH
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through Dec 3

- `11:18:15` data/warm/fmp/manifest.json (11.7 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:18:15` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:18:15` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 1 | dlq {} | sns_sent False telegram_sent False
- `11:18:15`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3049, "inflight": 0, "total": 3049}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:18:15` data/ciss-research/sovereign: 18 object(s) | newest world-state.json 4.0 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 331.7 h
- `11:18:15` data/repo-market: 2 object(s) | newest repo-market-history.json 13.4 h | oldest repo-market-history.json 13.4 h
- `11:18:15` data/dealer: 60 object(s)+ | newest 6641240070bc3651803f567a56464de2360f3fcade8cd5f772 37.7 h | oldest migration.json 1871.0 h
- `11:18:15` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2683.0 h
- `11:18:15` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2951.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:18:16` control 58.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:18:16` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
## I. statement-source-refresh journals of the red runs (Dec 4 47440921377, Dec 5 47577128092) - read-only

- `11:18:16` run 47440921377: journal status failed | started 2026-12-04T22:45:42.543888+00:00 | captures 0 | source_errors 3 | error_type ValueError | universe {"bytes": 3153055, "key": "***.bin", "sha256": "***"}
- `11:18:16`   stable/balance-sheet-statement limit=5 period=annual symbol=A -> RuntimeError | status failed | http 429 | requested 2026-12-04T22:45:49.479670+00:00 received 2026-12-04T22:45:49.767084+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:16`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:16`   stable/cash-flow-statement limit=5 period=annual symbol=A -> RuntimeError | status failed | http 429 | requested 2026-12-04T22:45:49.079572+00:00 received 2026-12-04T22:45:49.419953+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:16`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:16`   stable/income-statement limit=5 period=annual symbol=A -> RuntimeError | status failed | http 429 | requested 2026-12-04T22:45:48.679421+00:00 received 2026-12-04T22:45:49.004068+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:16`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:16` run 47577128092: journal status failed | started 2026-12-05T22:29:24.856604+00:00 | captures 1332 | source_errors 3 | error_type ValueError | universe {"bytes": 3151280, "key": "***.bin", "sha256": "***"}
- `11:18:16`   stable/balance-sheet-statement limit=5 period=annual symbol=HLT -> RuntimeError | status failed | http 429 | requested 2026-12-05T22:45:33.943269+00:00 received 2026-12-05T22:45:34.232618+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:16`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:16`   stable/cash-flow-statement limit=5 period=annual symbol=HLT -> RuntimeError | status failed | http 429 | requested 2026-12-05T22:45:34.421912+00:00 received 2026-12-05T22:45:34.713054+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:17`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:17`   stable/income-statement limit=5 period=annual symbol=HLT -> RuntimeError | status failed | http 429 | requested 2026-12-05T22:45:32.640738+00:00 received 2026-12-05T22:45:32.920551+00:00 | ratelimit None/None reset None | content-type application/json; charset=utf-8
- `11:18:17`     body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:18:17` ✅ read-only; nothing changed, nothing released, nothing re-invoked

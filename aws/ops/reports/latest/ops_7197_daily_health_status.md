# ops 7197 - daily health status 2026-12-03 (governor status + caps + events since ops 7150, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control; Thursday, day 3 of December; read-only)

**Status:** success  
**Duration:** 6.6s  
**Finished:** 2026-12-03T11:19:02+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | baseline_usd_day | bottom_age_h | breadth-thrust_age_h | budget_actual | budget_forecast | buyback-scanner_age_h | cadence-manifest_age_h | campaign-scan_age_h | canary-grid_age_h | canary-warroom_age_h | cap | capital-inflows-countries_age_h | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-all-cache_age_h | cftc-deep-view_age_h | ciss-dollar-shortage_age_h | ciss-sovereign-history_age_h | ciss-sovereign-world_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | compound-signals_age_h | corp-bonds_age_h | corporate-actions-index_age_h | corporate-actions__state_age_h | cot-desk_age_h | cot-desk_state_age_h | cot-extremes_age_h | cot-feed_age_h | country-risk-premiums_age_h | cq-feed_age_h | credit-before-equity-funds_age_h | credit-before-equity_age_h | credit_credit-before-equity-history_age_h | crisis-canaries_age_h | crypto-cot_age_h | cryptoquant-onchain_age_h | delta_objects | dollar-desk_age_h | dollar-desk_state_age_h | dollar-radar_age_h | engines_fresh | engines_missed_two_slots | equity-risk-premium_age_h | etf-flows_age_h | etf-true-flows_age_h | etf-universe_age_h | etf-universe_funds_age_h | eva-spread_age_h | events_since_7150 | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | gf-value_age_h | global-flow-map_age_h | global-markets-desk_age_h | global-markets_age_h | global-markets_state_age_h | global-sovereign-history_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | index-inclusion_age_h | industry-benchmarks_age_h | insider-trades_age_h | institutions_age_h | institutions_managers_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | options-flow-scanner_age_h | out_dead | out_fresh | out_missing | out_stale | outputs | portfolio_risk_age_h | portfolio_snapshot_age_h | projected_eom | providers_mof_weekly-securities_age_h | regime-map-prev_age_h | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-cik-ticker-map_age_h | sec-fund-holdings_age_h | sec-money-funds_age_h | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength-wide_age_h | strength_age_h | trade-map_age_h | version | versioning | warm_13f-harvest_manifest_age_h | warm_bis_xru_latest-summary_age_h | warm_cftc_history_manifest_age_h | warm_damodaran_manifest_age_h | warm_etf-bank_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_imf-full_manifest_age_h | warm_institutions__state_state.gz_age_h | warm_massive-standin__index_actions-manifest_age_h | warm_massive-standin__index_reference-manifest_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-datasets_manifest_age_h | warm_sec-ratios_manifest_age_h | warm_us-eod_manifest_age_h | warroom-history_age_h | whales_age_h | world-index_age_h | world-list_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 414.2 | 18.7 | 3.3 | 0 | 7.09 | 7.5 | 13.5 | 40.585 | 232.979 | 71.3 | 6.6 | 7.2 | 19.8 | 14.5 | 600.0 | 87.6 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 7.3 | 13.4 | 13.1 | 4.0 | 4.0 | 4.0 | 4.0 | 4.1 | 62.1 | 14.1 | 15.0 | 4.6 | 4.6 | 13.1 | 13.1 | 13.1 | 13.2 | 114.2 | 0.4 | 12.7 | 12.7 | 12.7 | 21.8 | 13.3 | 206.2 | 97252 | 11.4 | 11.4 | 16.0 | 711 | 38 | 60.0 | 23.7 | 19.4 | 23.1 | 23.1 | 10.6 | 1 | 364.3 | 8.8 | clear | clear | 13.3 | 11.6 | 11.5 | 11.5 | 11.5 | 17.0 | 17.0 | 3 | 278.2 | 70.3 | 114.2 | 14.1 | 11.9 | 11.9 | 7.5 | symdir $0.52; polygon-bank $0.47; feed-catalog $0.42; worldbank-full $0.32; eia-bank $0.31; research-backtest $0.17 | enforce | 8.8 | None | 40.59 | 0 | 13.2 | 151 | 1152 | 26 | 97 | 1426 | 11.6 | 1140.6 | 249.82 | 1.3 | 14.3 | 14.3 | 47.1 | 14.7 | 8.8 | 13.4 | 4.0 | 2026-11-28 4.29; 2026-11-29 4.29; 2026-11-30 7.05; 2026-12-01 4.16 | 23.1 | 12.4 | 12.4 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 7.2 | 2026-12-02 | 1351.614 | None | none | 7.6 | 7.6 | 22.1 | 1.6.1 | None | 1.9 | 13.7 | 13.6 | 12.0 | 23.5 | 8.3 | 8.1 | 239.9 | 11.9 | 7.6 | 7.0 | 8.1 | 12.4 | 4.0 | 8.6 | 14.5 | 70.1 | 30.6 | 30.6 |

## Log
## A. governor status

- `11:18:57` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:57` cap $600.0 (budget) | budget limit $600.0 actual $40.585 forecast $232.979
- `11:18:57` thresholds: {"baseline_usd_day": 7.09, "brake_at": 530.11, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 28.53, "freeze_at": 570.11, "freeze_line_floored": false, "frozen_eom": 60.47, "lag_buffer": 7.09, "mtd": 40.59, "projected_eom": 249.82, "reserve": 29.89, "residual_usd_day": 0.45, "sources": {"budget_actual": 40.585, "ce_mtd": 40.5845}}
- `11:18:57` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:18:57` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:18:57` anomaly held (ANOM): none
- `11:18:57` fuse: {"checked_at": "2026-12-03T11:07:37.769623+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.26, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-cq-feed", 0.07], ["justhodl-cycle-features", 0.05], ["justhodl-apac-leadlag", 0.03], ["justhodl-sdmx-walker", 0.02], ["justhodl-signal-scorecard", 0.02], ["justhodl-earnings-sentiment", 0.01], ["justhodl-episode-reference", 0.01], ["justhodl-stakes-harvest", 0.01]]}
- `11:18:57` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 20 functions ran, fleet $0.26/day; month-to-date top: justhodl-symdir $0.52, justhodl-polygon-bank $0.46, justhodl-feed-catalog $0.42"], "mode": "enforce", "mtd": 40.59, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.09, "brake_at": 530.11, "budget_forecast": 232.979, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 28.54, "freeze_at": 570.11, "freeze_line_floored": false, "frozen_eom": 60.48, "lag_buffer": 7.09, "mtd": 40.59, "projected_eom": 249.87, "reserve": 29.89, "residual_source": "min7", "residual_usd_day": 0.45, "sources": {"budget
- `11:18:57` cadence sentinel: {"checked": 866, "checked_at": "2026-12-03T00:07:37.812045+00:00", "day": "2026-12-03", "errors": [], "violators": []} | fixed entries: 0
- `11:18:57` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {}, "month": "2026-12", "suspects": {}}
- `11:18:57` meter: {"active": 20, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:18:57` storage: day 2026-12-02 | versioning None | warn_days None | trip_days None
- `11:18:57` storage last assessment: {"day": "2026-12-01", "delta_gb": 9.53, "delta_objects": 97252, "delta_pct": 0.71, "gb": 1351.614, "level": null, "objects": 11242947, "prev": "2026-11-30", "prev_gb": 1342.084, "reason": "growth +9.5 GB (+0.7%), +97252 objects over 2026-12-01"}
- `11:18:57` S3 $/day (storage.s3_usd): {"2026-11-18": 4.0734, "2026-11-19": 7.3582, "2026-11-20": 4.4508, "2026-11-21": 6.1709, "2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545, "2026-11-28": 4.2918, "2026-11-29": 4.2868, "2026-11-30": 7.0457, "2026-12-01": 4.1562}
- `11:18:57` S3 line, last 8 days: 2026-11-24 $3.84, 2026-11-25 $4.07, 2026-11-26 $4.17, 2026-11-27 $4.35, 2026-11-28 $4.29, 2026-11-29 $4.29, 2026-11-30 $7.05, 2026-12-01 $4.16  (Nov 26-30: 4.17 / 4.35 / 4.29 / 4.3x / 6.80 - Nov 30 was the first $6+ day since write-if-changed (Nov 21); Dec 1 and 2 were session days too - two $6+ days WITHOUT a session means a daily rewriter is back)
- `11:18:57` service spend 2026-11-28: total $6.95 | Amazon Simple Storage Service $4.29, AWS Lambda $1.81, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.08
- `11:18:57` service spend 2026-11-29: total $7.06 | Amazon Simple Storage Service $4.29, AWS Lambda $1.92, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:57` service spend 2026-11-30: total $10.01 | Amazon Simple Storage Service $7.05, AWS Lambda $2.09, AmazonCloudWatch $0.42, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:18:57` service spend 2026-12-01: total $35.45 | AWS Business Support+ $29.00, Amazon Simple Storage Service $4.16, Amazon Route 53 $1.50, AmazonCloudWatch $0.29, Amazon DynamoDB $0.13, AWS Secrets Manager $0.12
- `11:18:57` storage fuse advanced: day 2026-12-02 (was 2026-12-01 at the Dec 2 run)
- `11:18:57` object delta for 2026-12-01: +97252 (Nov 24-30: +124,779 / +82,373 / +125,163 / +73,742 / +79,082 / +110,052 / +193,544 - the +100k days were session days; Dec 1 carried the chart-proxy / fleet-deploy session, Dec 2 the corporate-actions / shelf / ratios / warehouse-first session)
- `11:18:57` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:57` storage_selftest live days: {"2026-11-27": {"gb": 1314.173, "objects": 10763017}, "2026-11-28": {"gb": 1321.592, "objects": 10842099}, "2026-11-29": {"gb": 1331.258, "objects": 10952151}, "2026-11-30": {"gb": 1342.084, "objects": 11145695}, "2026-12-01": {"gb": 1351.614, "objects": 11242947}}
- `11:18:57` storage_selftest live partial: {}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:57` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:57` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:18:57` month-to-date top 25: symdir $0.52, polygon-bank $0.47, feed-catalog $0.42, worldbank-full $0.32, eia-bank $0.31, research-backtest $0.17, signal-genealogy $0.12, causality-scanner $0.12, katlin $0.10, fmp-walker $0.09, bottom $0.08, bank-histories $0.08, data-census $0.08, thesis-engine $0.08, outcome-checker $0.07, wl-engines $0.07, institutions $0.07, bank-factors $0.07, sec-ratios $0.06, fundamental-census $0.06
## C. governor event records since ops 7150 (2026-12-02 11:16 UTC) and the relay marker

- `11:18:57` event records since the Dec 2 run: 1 | kinds {'.783789Z-service-spend': 1} | newest spend-governor/events/20261202T210737.783789Z-service-spend.json (expected: a service-spend record for Dec 1 - the $29 support instalment, same cause as #138; governor-alerts relayed nothing in the window)
- `11:18:57` the 1 record(s) are service-spend notices (the day-1 support instalment) - informational
- `11:18:58` relay marker 47.1 h old: 3 relayed keys | {"last_key": "***.791633Z-month-close.json", "updated": "2026-12-01T12:11:04.970187Z", "issues_opened": 1}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:58` manifest 2026-12-03T04:56:26.595228+00:00: 807 engines, 1426 declared data/ keys
- `11:19:00` outputs by tier: {'DEAD': 151, 'FRESH': 1152, 'STALE': 97, 'MISSING': 26} (Wed Dec 2, ops 7150: fresh 1159, stale 80, dead 152, missing 24 of 1,415 with 804 engines; a Thursday 11 UTC should read about the same)
- `11:19:00` SILENT engines - ALL outputs 54 h - 7 d old (Wed Dec 2: 27 - the weekly set; Mon Nov 30: 91; a Thursday should read 25-45): 38
- `11:19:00`   naaim: 1 output(s) 138-138 h
- `11:19:00`   liquidity-profile: 1 output(s) 133-133 h
- `11:19:00`   base-rates: 1 output(s) 117-117 h
- `11:19:00`   spx-beaters: 1 output(s) 117-117 h
- `11:19:00`   beaters-grader: 1 output(s) 116-116 h
- `11:19:00`   forward-returns: 1 output(s) 104-104 h
- `11:19:00`   symbol-dictionary: 1 output(s) 102-102 h
- `11:19:00`   xbrl-fundamentals: 2 output(s) 101-101 h
- `11:19:00`   spx-history: 1 output(s) 99-99 h
- `11:19:00`   alpha-calibrator: 2 output(s) 98-98 h
- `11:19:00`   gsi-calibrator: 1 output(s) 98-98 h
- `11:19:00`   jsi-calibrator: 1 output(s) 98-98 h
- `11:19:00`   gsi-horizons: 1 output(s) 98-98 h
- `11:19:00`   signal-orthogonality: 1 output(s) 98-98 h
- `11:19:00`   edge-discovery: 2 output(s) 96-96 h
- `11:19:00`   bagger-engine: 1 output(s) 95-95 h
- `11:19:00`   strategy-portfolio: 1 output(s) 95-95 h
- `11:19:00`   hiring-velocity: 1 output(s) 95-95 h
- `11:19:00`   provider-window-sentinel: 1 output(s) 93-93 h
- `11:19:00`   ma-target-predictor: 1 output(s) 93-93 h
- `11:19:00`   weekly-ai-review: 1 output(s) 93-93 h
- `11:19:00`   capital-inflows-countries: 1 output(s) 88-88 h
- `11:19:00`   meta-improver: 1 output(s) 85-85 h
- `11:19:00`   signal-halflife: 2 output(s) 77-77 h
- `11:19:00`   fabrication-weekly: 1 output(s) 77-77 h
- `11:19:00`   playbook-engine: 2 output(s) 76-76 h
- `11:19:00`   13f-clone-alpha: 1 output(s) 75-75 h
- `11:19:00`   sec-bulk: 1 output(s) 74-74 h
- `11:19:00`   bis-crossborder: 1 output(s) 73-73 h
- `11:19:00`   seasonality: 1 output(s) 72-72 h
- `11:19:00`   smart-money-13f: 1 output(s) 72-72 h
- `11:19:00`   buyback-scanner: 1 output(s) 71-71 h
- `11:19:00`   index-inclusion: 1 output(s) 70-70 h
- `11:19:00`   whales: 1 output(s) 70-70 h
- `11:19:00`   equity-ftd: 1 output(s) 68-68 h
- `11:19:00`   fund-owners: 4 output(s) 59-59 h
- `11:19:00`   signal-fabric: 3 output(s) 59-59 h
- `11:19:00`   methodology-scout: 3 output(s) 57-57 h
- `11:19:00` engines with at least one output < 30 h: 711 of 807 (Wed Dec 2: 712 of 804; Mon Nov 30: 637 of 797)
- `11:19:00` STALE 30h-7d (97), youngest 40: world-_state/converted.json.gz 31h, world-index.json 31h, world-list.json 31h, dark-pool-weekly.json 32h, warm/dark-pool-weekly/_state/state.json.gz 32h, inventory-drawdown.json 36h, readthrough-state.json 37h, dealer-survey.json 43h, 13f-etf-classes-learned.json 43h, _state/bea-walk.json 45h, warm/usgov/bea/parameter-map.json 45h, warm/usgov/bea/catalog.json 45h, warm/usgov/bea/nipa-t10101.json.gz 45h, backlog-coverage-cache.json 48h, brain-constitution.json 50h, brain-history.json 50h, brain.json 50h, canary-record.json 52h, warroom-replay.json 52h, warroom-weights.json 52h, fundamental-census-history.json 53h, fundamental-census-matrix.json 53h, fundamental-census.json 53h, _state/fundamental-census-cursor.json 53h, asset-discovery.json 53h, brain-compiler.json 53h, methodology-gaps.json 57h, methodology-kb.json 57h, source-intel.json 57h, fabric-events.json 59h, signal-fabric.json 59h, feature-bus.json 59h, fund-owners.json 59h, fund-owners/funds.json 59h, fund-owners/stocks.json 59h, warm/fund-owners/_state/state.json.gz 59h, equity-risk-premium.json 60h, warm/cftc/history/markets.json 62h, compound-history.json 62h, dark-pool-weekly/stocks.json 66h
- `11:19:00` DEAD >=7d (151); crossed the line since the Dec 2 run (0): 
- `11:19:00` MISSING objects (26): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom, warm/massive-standin/_index/coin-volume-scale.json.gz<-justhodl-exchange-bars, warm/massive-standin/splits-recent/latest.json.gz<-justhodl-actions-index
- `11:19:00` watched outputs (desks, banks, monitors):
- `11:19:00`   data/strength.json: 7.6 h old (4481286 B) -> FRESH
- `11:19:00`   data/strength-wide.json: 7.6 h old (2130721 B) -> FRESH
- `11:19:00`   data/leaders.json: 7.5 h old (3108910 B) -> FRESH
- `11:19:00`   data/bottom.json: 7.5 h old (2330049 B) -> FRESH
- `11:19:00`   data/stock-volatility.json: 7.2 h old (2787800 B) -> FRESH
- `11:19:00`   data/campaign-scan.json: 7.2 h old (2356413 B) -> FRESH
- `11:19:00`   data/etf-true-flows.json: 19.4 h old (1120154 B) -> FRESH
- `11:19:00`   data/ici-flows.json: 278.2 h old (32177 B) -> DEAD
- `11:19:00`   data/13f-book.json: 18.7 h old (2438685 B) -> FRESH
- `11:19:00`   data/warm/polygon-full/eod/manifest.json: 8.1 h old (1580 B) -> FRESH
- `11:19:00`   data/warm/factor-book/manifest.json: 8.3 h old (20297 B) -> FRESH
- `11:19:00`   data/warm/history-book/manifest.json: 8.1 h old (11580 B) -> FRESH
- `11:19:00`   data/corporate-actions/_state.json: 4.6 h old (66 B) -> FRESH
- `11:19:00`   data/_freshness-monitor.json: 3.3 h old (1119013 B) -> FRESH
- `11:19:00`   _health/fleet.json: 8.8 h old (10911 B) -> FRESH
- `11:19:00`   _health/cadence-manifest.json: 6.6 h old (114940 B) -> FRESH
- `11:19:00`   data/ciss-stress.json: 4.1 h old (4620609 B) -> FRESH
- `11:19:00`   data/ciss-sovereign.json: 4.0 h old (820867 B) -> FRESH
- `11:19:00`   data/ciss-sovereign-world.json: 4.0 h old (758929 B) -> FRESH
- `11:19:00`   data/ciss-dollar-shortage.json: 4.0 h old (1021294 B) -> FRESH
- `11:19:00`   data/ciss-sovereign-history.json: 4.0 h old (2335349 B) -> FRESH
- `11:19:00`   data/10kq-filings.json: 414.2 h old (6573546 B) -> DEAD
- `11:19:00`   data/insider-trades.json: 14.1 h old (2075503 B) -> FRESH
- `11:19:00`   data/regime-map.json: 14.3 h old (226821 B) -> FRESH
- `11:19:00`   data/regime-map-prev.json: 14.3 h old (27190 B) -> FRESH
- `11:19:00`   data/credit-before-equity.json: 12.7 h old (3213291 B) -> FRESH
- `11:19:00`   credit/credit-before-equity-history.json: 12.7 h old (130221 B) -> FRESH
- `11:19:00`   data/global-flow-map.json: 11.6 h old (187613 B) -> FRESH
- `11:19:00`   data/etf-flows.json: 23.7 h old (95482 B) -> FRESH
- `11:19:00`   data/feed-catalog.json: 364.3 h old (20011493 B) -> DEAD
- `11:19:00`   data/sec-fund-holdings.json: 12.4 h old (54443 B) -> FRESH
- `11:19:00`   data/sec-money-funds.json: 12.4 h old (65310 B) -> FRESH
- `11:19:00`   data/warm/sec-datasets/manifest.json: 12.4 h old (185242 B) -> FRESH
- `11:19:00`   data/credit-before-equity-funds.json: 12.7 h old (6379378 B) -> FRESH
- `11:19:00`   data/corp-bonds.json: 15.0 h old (9110114 B) -> FRESH
- `11:19:00`   data/breadth-thrust.json: 13.5 h old (9690 B) -> FRESH
- `11:19:00`   data/cds-desk.json: 7.3 h old (1432752 B) -> FRESH
- `11:19:00`   data/providers/mof/weekly-securities.json: 1.3 h old (187666 B) -> FRESH
- `11:19:00`   data/canary-warroom.json: 14.5 h old (187695 B) -> FRESH
- `11:19:00`   data/warroom-history.json: 14.5 h old (80853 B) -> FRESH
- `11:19:00`   data/canary-grid.json: 19.8 h old (30269 B) -> FRESH
- `11:19:00`   data/crisis-canaries.json: 21.8 h old (12845 B) -> FRESH
- `11:19:00`   data/country-risk-premiums.json: 114.2 h old (15825 B) -> STALE
- `11:19:00`   data/equity-risk-premium.json: 60.0 h old (78928 B) -> STALE
- `11:19:01`   data/industry-benchmarks.json: 114.2 h old (213012 B) -> STALE
- `11:19:01`   data/warm/damodaran/manifest.json: 12.0 h old (116521 B) -> FRESH
- `11:19:01`   data/eva-spread.json: 10.6 h old (147362 B) -> FRESH
- `11:19:01`   data/gf-value.json: 13.3 h old (493384 B) -> FRESH
- `11:19:01`   data/cot-desk.json: 13.1 h old (1678412 B) -> FRESH
- `11:19:01`   data/cot-feed.json: 13.2 h old (33006 B) -> FRESH
- `11:19:01`   data/crypto-cot.json: 13.3 h old (1470 B) -> FRESH
- `11:19:01`   data/cftc-deep-view.json: 13.1 h old (12078 B) -> FRESH
- `11:19:01`   data/cot-extremes.json: 13.1 h old (201 B) -> FRESH
- `11:19:01`   data/cftc-all-cache.json: 13.4 h old (89542 B) -> FRESH
- `11:19:01`   data/warm/cftc/history/manifest.json: 13.6 h old (65208 B) -> FRESH
- `11:19:01`   data/cot-desk/state.json: 13.1 h old (12301 B) -> FRESH
- `11:19:01`   data/global-markets.json: 11.5 h old (25975 B) -> FRESH
- `11:19:01`   data/global-markets-desk.json: 11.5 h old (534105 B) -> FRESH
- `11:19:01`   data/global-sovereign.json: 17.0 h old (35237 B) -> FRESH
- `11:19:01`   data/global-sovereign-history.json: 17.0 h old (13191 B) -> FRESH
- `11:19:01`   data/global-markets/state.json: 11.5 h old (3829 B) -> FRESH
- `11:19:01`   data/compound-history.json: 62.1 h old (80092 B) -> STALE
- `11:19:01`   data/compound-signals.json: 14.1 h old (1883384 B) -> FRESH
- `11:19:01`   data/options-flow-scanner.json: 13.2 h old (17150963 B) -> FRESH
- `11:19:01`   data/dollar-desk.json: 11.4 h old (482414 B) -> FRESH
- `11:19:01`   data/dollar-desk/state.json: 11.4 h old (9563 B) -> FRESH
- `11:19:01`   data/dollar-radar.json: 16.0 h old (1042948 B) -> FRESH
- `11:19:01`   data/warm/bis/xru/latest-summary.json: 13.7 h old (461 B) -> FRESH
- `11:19:01`   data/capital-inflows-countries.json: 87.6 h old (338450 B) -> STALE
- `11:19:01`   data/trade-map.json: 22.1 h old (256080 B) -> FRESH
- `11:19:01`   data/world-data/index.json: 30.6 h old (5169 B) -> STALE
- `11:19:01`   data/world-data/list.json: 30.6 h old (443343 B) -> STALE
- `11:19:01`   data/warm/us-eod/manifest.json: 8.6 h old (1334 B) -> FRESH
- `11:19:01`   data/institutions.json: 11.9 h old (517931 B) -> FRESH
- `11:19:01`   data/institutions/managers.json: 11.9 h old (1528104 B) -> FRESH
- `11:19:01`   data/warm/institutions/_state/state.json.gz: 11.9 h old (275584 B) -> FRESH
- `11:19:01`   data/warm/etf-bank/manifest.json: 23.5 h old (2930 B) -> FRESH
- `11:19:01`   data/etf-universe.json: 23.1 h old (433233 B) -> FRESH
- `11:19:01`   data/etf-universe/funds.json: 23.1 h old (1443263 B) -> FRESH
- `11:19:01`   data/warm/13f-harvest/manifest.json: 1.9 h old (1524 B) -> FRESH
- `11:19:01`   data/ici-flows.json: 278.2 h old (32177 B) -> DEAD
- `11:19:01` ⚠   data/equity-research.json: missing
- `11:19:01`   data/warm/imf-full/manifest.json: 239.9 h old (462 B) -> DEAD
- `11:19:01`   data/buyback-scanner.json: 71.3 h old (76039 B) -> STALE
- `11:19:01`   data/index-inclusion.json: 70.3 h old (5563 B) -> STALE
- `11:19:01`   data/whales.json: 70.1 h old (735462 B) -> STALE
- `11:19:01`   portfolio/risk.json: 11.6 h old (44286 B) -> FRESH
- `11:19:01`   portfolio/snapshot.json: 1140.6 h old (641201 B) -> DEAD
- `11:19:01`   data/cryptoquant-onchain.json: 206.2 h old (200387 B) -> DEAD
- `11:19:01`   data/cq-feed.json: 0.4 h old (17139 B) -> FRESH
- `11:19:01`   data/sec-cik-ticker-map.json: 23.1 h old (149624 B) -> FRESH
- `11:19:01`   data/corporate-actions-index.json: 4.6 h old (1122985 B) -> FRESH
- `11:19:01`   data/warm/massive-standin/_index/actions-manifest.json: 7.6 h old (950 B) -> FRESH
- `11:19:01`   data/warm/massive-standin/_index/reference-manifest.json: 7.0 h old (1388 B) -> FRESH
- `11:19:01`   data/warm/sec-ratios/manifest.json: 4.0 h old (4620 B) -> FRESH
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through Dec 2

- `11:19:02` data/warm/fmp/manifest.json (11.7 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:19:02` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:19:02` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 2 | dlq {} | sns_sent True telegram_sent False
- `11:19:02`   alert: {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 4, "errors": 0, "throttles": 3, "error_rate_pct": 0.0}
- `11:19:02`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3090, "inflight": 0, "total": 3090}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:19:02` data/ciss-research/sovereign: 15 object(s) | newest world-state.json 4.0 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 259.7 h
- `11:19:02` data/repo-market: 2 object(s) | newest repo-market-history.json 13.4 h | oldest repo-market-history.json 13.4 h
- `11:19:02` data/dealer: 60 object(s)+ | newest dealer-gex.json 14.7 h | oldest migration.json 1799.0 h
- `11:19:02` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2611.0 h
- `11:19:02` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2879.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:19:02` control 55.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:19:02` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
- `11:19:02` ✅ read-only; nothing changed, nothing released, nothing re-invoked

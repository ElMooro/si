# ops 7317 - daily health status 2026-12-07 (governor status + caps + events since ops 7248, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control, the statement-source-refresh journal of the Dec 6 red run; Monday, day 7 of December, one day after a session weekend; read-only)

**Status:** success  
**Duration:** 15.6s  
**Finished:** 2026-12-07T11:18:45+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | anomaly_holds_month | baseline_usd_day | breadth-thrust_age_h | budget_actual | budget_forecast | buyback-scanner_age_h | cadence-manifest_age_h | campaign-scan_age_h | canary-warroom_age_h | cap | capital-inflows-countries_age_h | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-deep-view_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | corp-bonds_age_h | corporate-actions-index_age_h | corporate-actions__state_age_h | cot-desk_age_h | country-risk-premiums_age_h | cq-feed_age_h | credit-before-equity_age_h | crisis-canaries_age_h | cryptoquant-onchain_age_h | delta_objects | dollar-desk_age_h | engines_fresh | engines_missed_two_slots | etf-flows_age_h | etf-true-flows_age_h | etf-universe_age_h | events_since_7248 | fails-to-deliver_age_h | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | global-flow-map_age_h | global-markets_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | index-inclusion_age_h | industry-benchmarks_age_h | insider-trades_age_h | institutions_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | out_dead | out_fresh | out_missing | out_stale | outputs | plumbing-gauges_age_h | portfolio_risk_age_h | portfolio_snapshot_age_h | projected_eom | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-cik-ticker-map_age_h | sec-fund-holdings_age_h | sec-money-funds_age_h | ssr_47710361073_http | ssr_47710361073_status | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength_age_h | symdir_fred-titles_age_h | version | versioning | warm_13f-harvest_manifest_age_h | warm_damodaran_manifest_age_h | warm_etf-bank_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_imf-full_manifest_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-ratios_manifest_age_h | warm_us-eod_manifest_age_h | whales_age_h | world-index_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 510.2 | 18.7 | 3.3 | 0 | {"openbb-websocket-handler": 1} | 6.77 | 13.5 | 36.265 | 217.363 | 167.3 | 1.6 | 7.2 | 14.5 | 600.0 | 183.6 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 55.3 | 13.1 | 4.0 | 4.1 | 158.0 | 63.0 | 4.6 | 4.6 | 13.1 | 210.2 | 96.4 | 12.7 | 21.8 | 302.2 | 69215 | 11.4 | 645 | 103 | 23.7 | 19.4 | 23.1 | 0 | 3.6 | 460.3 | 8.8 | clear | clear | 59.6 | 11.5 | 17.0 | 3 | 374.2 | 166.3 | 210.2 | 14.1 | 35.9 | 7.5 | symdir $1.50; polygon-bank $1.19; eia-bank $0.81; data-census $0.52; feed-catalog $0.50; signal-genealogy $0.34 | enforce | 8.8 | None | 36.27 | 2 | 151 | 1031 | 24 | 239 | 1445 | 14.9 | 11.6 | 1236.6 | 209.07 | 14.3 | 74.6 | 61.7 | 8.8 | 13.4 | 4.0 | 2026-12-02 4.50; 2026-12-03 4.36; 2026-12-04 3.81; 2026-12-05 3.60 | 119.1 | 12.5 | 12.5 | {"429": 3} | failed/1465 captures/3 errors | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 7.2 | 2026-12-06 | 1386.595 | None | none | 7.6 | 0.2 | 1.6.1 | None | 1.9 | 12.0 | 23.5 | 8.3 | 8.1 | 335.9 | 8.1 | 4.1 | 8.6 | 166.1 | 126.6 |

## Log
## A. governor status

- `11:18:32` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:18:32` cap $600.0 (budget) | budget limit $600.0 actual $36.265 forecast $217.363
- `11:18:32` thresholds: {"baseline_usd_day": 6.77, "brake_at": 490.66, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 24.53, "freeze_at": 530.66, "freeze_line_floored": false, "frozen_eom": 95.6, "lag_buffer": 6.77, "mtd": 36.27, "projected_eom": 209.07, "reserve": 69.34, "residual_usd_day": 2.14, "sources": {"budget_actual": 36.265, "ce_mtd": 36.265}}
- `11:18:32` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:18:32` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:18:32` anomaly held (ANOM): none
- `11:18:32` fuse: {"checked_at": "2026-12-07T11:07:37.719171+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 2.14, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-symdir", 1.86], ["justhodl-cycle-features", 0.07], ["justhodl-apac-leadlag", 0.05], ["justhodl-tv-bars", 0.04], ["justhodl-signal-scorecard", 0.03], ["justhodl-sdmx-walker", 0.02], ["justhodl-taiwan-revenue", 0.02], ["justhodl-episode-reference", 0.01]]}
- `11:18:32` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 26 functions ran, fleet $2.14/day; month-to-date top: justhodl-symdir $1.50, justhodl-polygon-bank $1.19, justhodl-eia-bank $0.81"], "mode": "enforce", "mtd": 36.27, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 6.77, "brake_at": 490.65, "budget_forecast": 217.363, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 24.54, "freeze_at": 530.65, "freeze_line_floored": false, "frozen_eom": 95.62, "lag_buffer": 6.77, "mtd": 36.27, "projected_eom": 209.12, "reserve": 69.35, "residual_source": "min7", "residual_usd_day": 2.14, "sources": {"budget_act
- `11:18:32` cadence sentinel: {"checked": 861, "checked_at": "2026-12-07T00:07:37.902433+00:00", "day": "2026-12-07", "errors": [], "violators": []} | fixed entries: 0
- `11:18:32` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {"openbb-websocket-handler": 1}, "month": "2026-12", "suspects": {"justhodl-tv-bars": "2026-12-07T11:07:37.719171+00:00"}}
- `11:18:32` meter: {"active": 26, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:18:32` storage: day 2026-12-06 | versioning None | warn_days None | trip_days None
- `11:18:32` storage last assessment: {"day": "2026-12-05", "delta_gb": 4.41, "delta_objects": 69215, "delta_pct": 0.32, "gb": 1386.595, "level": null, "objects": 11639739, "prev": "2026-12-04", "prev_gb": 1382.185, "reason": "growth +4.4 GB (+0.3%), +69215 objects over 2026-12-05"}
- `11:18:32` S3 $/day (storage.s3_usd): {"2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545, "2026-11-28": 4.2918, "2026-11-29": 4.2868, "2026-11-30": 7.0457, "2026-12-01": 4.1562, "2026-12-02": 4.4959, "2026-12-03": 4.357, "2026-12-04": 3.811, "2026-12-05": 3.6005}
- `11:18:32` S3 line, last 8 days: 2026-11-28 $4.29, 2026-11-29 $4.29, 2026-11-30 $7.05, 2026-12-01 $4.16, 2026-12-02 $4.50, 2026-12-03 $4.36, 2026-12-04 $3.81, 2026-12-05 $3.60  (Dec 2 $4.50, Dec 3 $4.36, Dec 4 $3.81 at the Dec 6 run; Dec 5 quiet, Dec 6 a session day - a $6+ day on Dec 5 WITHOUT a session means a daily rewriter)
- `11:18:32` service spend 2026-12-02: total $5.29 | Amazon Simple Storage Service $4.50, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:32` service spend 2026-12-03: total $5.21 | Amazon Simple Storage Service $4.36, AmazonCloudWatch $0.34, AWS Secrets Manager $0.12, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:18:32` service spend 2026-12-04: total $6.18 | Amazon Simple Storage Service $3.81, AWS Lambda $1.61, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:18:32` service spend 2026-12-05: total $5.83 | Amazon Simple Storage Service $3.60, AWS Lambda $1.46, AmazonCloudWatch $0.33, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:18:32` storage fuse advanced: day 2026-12-06 (was 2026-12-05 at the Dec 6 run)
- `11:18:32` object delta for 2026-12-05: +69215 (Dec 2 +150,331 session; Dec 3 +94,806; Dec 4 +82,440 quiet; Dec 6 was a session day with several new banks)
- `11:18:32` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:18:32` storage_selftest live days: {"2026-12-01": {"gb": 1351.614, "objects": 11242947}, "2026-12-02": {"gb": 1363.142, "objects": 11393278}, "2026-12-03": {"gb": 1374.443, "objects": 11488084}, "2026-12-04": {"gb": 1382.185, "objects": 11570524}, "2026-12-05": {"gb": 1386.595, "objects": 11639739}}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:18:32` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:18:32` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:18:32` month-to-date top 25: symdir $1.50, polygon-bank $1.19, eia-bank $0.81, data-census $0.52, feed-catalog $0.50, signal-genealogy $0.34, worldbank-full $0.32, fmp-walker $0.27, research-backtest $0.26, katlin $0.23, outcome-checker $0.22, thesis-engine $0.19, bank-histories $0.19, causality-scanner $0.18, wl-engines $0.17, institutions $0.15, tradingview $0.15, bank-factors $0.15, fmp-bank $0.15, bottom $0.13
## C. governor event records since ops 7248 (2026-12-06 11:17 UTC) and the relay marker

- `11:18:33` event records since the Dec 6 run: 0 | kinds {} | newest - (expected: none; no governor issue since #177)
- `11:18:33` relay marker 74.6 h old: 3 relayed keys | {"last_key": "***.749638Z-anomaly-release.json", "updated": "2026-12-04T08:40:54.879750Z", "issues_opened": 2}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:18:33` manifest 2026-12-07T10:33:54.075011+00:00 (engine-manifest.v3): 815 engines with data/ keys of 954 listed, 1445 declared data/ keys
- `11:18:38` outputs by tier: {'DEAD': 151, 'FRESH': 1031, 'STALE': 239, 'MISSING': 24} (Sun Dec 6, ops 7248: fresh 1016, stale 242, dead 150, missing 24 of 1,432 with 809 engines; Thu Dec 3: 1152 / 97 / 151 / 26; a Monday 11 UTC should sit between)
- `11:18:38` SILENT engines - ALL outputs 54 h - 7 d old (Sun Dec 6: 33, all weekly; Mon Nov 30: 91 after a weekend): 103
- `11:18:38`   buyback-scanner: 1 output(s) 167-167 h
- `11:18:38`   index-inclusion: 1 output(s) 166-166 h
- `11:18:38`   whales: 1 output(s) 166-166 h
- `11:18:38`   equity-ftd: 1 output(s) 164-164 h
- `11:18:38`   fund-owners: 4 output(s) 155-155 h
- `11:18:38`   methodology-scout: 3 output(s) 153-153 h
- `11:18:38`   fundamental-census: 4 output(s) 149-149 h
- `11:18:38`   warroom-weights: 3 output(s) 148-148 h
- `11:18:38`   brain-sync: 3 output(s) 146-146 h
- `11:18:38`   nyfed-dealer-survey: 1 output(s) 139-139 h
- `11:18:38`   inventory-drawdown: 1 output(s) 132-132 h
- `11:18:38`   world-data: 3 output(s) 127-127 h
- `11:18:38`   etf-census: 2 output(s) 125-125 h
- `11:18:38`   fi-census: 2 output(s) 124-124 h
- `11:18:38`   cq-feed: 2 output(s) 96-96 h
- `11:18:38`   gdelt-sentiment: 1 output(s) 80-80 h
- `11:18:38`   analyst-consensus: 1 output(s) 72-72 h
- `11:18:38`   self-improvement: 1 output(s) 71-71 h
- `11:18:38`   short-pressure: 1 output(s) 71-71 h
- `11:18:38`   esi: 2 output(s) 71-71 h
- `11:18:38`   coffee-can: 2 output(s) 70-70 h
- `11:18:38`   digest-trends-ai: 2 output(s) 70-70 h
- `11:18:38`   price-redundancy: 2 output(s) 70-70 h
- `11:18:38`   fundamentals-engine: 1 output(s) 70-70 h
- `11:18:38`   asset-discovery: 1 output(s) 70-70 h
- `11:18:38`   brain-compiler: 1 output(s) 70-70 h
- `11:18:38`   political-trades: 1 output(s) 70-70 h
- `11:18:38`   term-premium: 1 output(s) 70-70 h
- `11:18:38`   pm-decision: 2 output(s) 69-69 h
- `11:18:38`   global-liquidity: 2 output(s) 69-69 h
- `11:18:38`   strategist: 1 output(s) 69-69 h
- `11:18:38`   sellside-views: 1 output(s) 69-69 h
- `11:18:38`   earnings-nlp: 1 output(s) 69-69 h
- `11:18:38`   china-liquidity: 2 output(s) 69-69 h
- `11:18:38`   premortem-engine: 2 output(s) 68-68 h
- `11:18:38`   convexity-scorer: 1 output(s) 68-68 h
- `11:18:38`   failure-library: 1 output(s) 68-68 h
- `11:18:38`   bank-stress: 2 output(s) 68-68 h
- `11:18:38`   repo-lending: 1 output(s) 67-67 h
- `11:18:38`   chart-vision: 1 output(s) 67-67 h
- `11:18:38`   auction-grader: 1 output(s) 67-67 h
- `11:18:38`   auction-tail: 1 output(s) 67-67 h
- `11:18:38`   forensic-screen: 1 output(s) 66-66 h
- `11:18:38`   naaim: 1 output(s) 66-66 h
- `11:18:38`   macro-nowcast: 1 output(s) 65-65 h
- `11:18:38`   polygon-options-flow: 2 output(s) 64-64 h
- `11:18:38`   trade-tickets: 1 output(s) 64-64 h
- `11:18:38`   auction-desk: 7 output(s) 64-64 h
- `11:18:38`   bond-warroom: 3 output(s) 64-64 h
- `11:18:38`   powell-pivot: 1 output(s) 63-63 h
- `11:18:38`   streaming-fanout: 9 output(s) 63-63 h
- `11:18:38`   corp-bonds: 1 output(s) 63-63 h
- `11:18:38`   cross-asset-regime: 2 output(s) 63-63 h
- `11:18:38`   dealer-gex: 2 output(s) 63-63 h
- `11:18:38`   capex-pulse: 2 output(s) 63-63 h
- `11:18:38`   tiingo-news: 1 output(s) 63-63 h
- `11:18:38`   trend-reversal: 2 output(s) 62-62 h
- `11:18:38`   crypto-etf-arb: 1 output(s) 62-62 h
- `11:18:38`   prediction-snapshotter: 1 output(s) 62-62 h
- `11:18:38`   compound-aggregator: 5 output(s) 62-158 h
- `11:18:38`   sector-flow-state: 1 output(s) 62-62 h
- `11:18:38`   13f-price-divergence: 1 output(s) 62-62 h
- `11:18:38`   consensus-bottom: 1 output(s) 62-62 h
- `11:18:38`   live-pulse: 2 output(s) 62-62 h
- `11:18:38`   pnl-tracker: 2 output(s) 62-62 h
- `11:18:38`   shadow-lab: 1 output(s) 62-62 h
- `11:18:38`   ma200-reclaim: 2 output(s) 62-62 h
- `11:18:38`   master-ranker: 1 output(s) 62-62 h
- `11:18:38`   squeeze-fuel: 1 output(s) 62-62 h
- `11:18:38`   cds-proxy: 1 output(s) 62-62 h
- `11:18:38`   commodity-curves: 1 output(s) 61-61 h
- `11:18:38`   factor-returns: 2 output(s) 61-61 h
- `11:18:38`   accumulation-radar: 2 output(s) 61-61 h
- `11:18:38`   options-gamma: 1 output(s) 61-61 h
- `11:18:38`   polygon-today: 2 output(s) 61-61 h
- `11:18:38`   spx-ma: 1 output(s) 61-61 h
- `11:18:38`   fifx-vol-migration: 2 output(s) 61-61 h
- `11:18:38`   dix: 2 output(s) 61-61 h
- `11:18:38`   sp500: 2 output(s) 61-61 h
- `11:18:38`   liquidity-profile: 1 output(s) 61-61 h
- `11:18:38` engines with at least one output < 30 h: 645 of 815 (Sun Dec 6: 633 of 809; Thu Dec 3: 711 of 807)
- `11:18:38` STALE 30h-7d (239), youngest 40: symbol-dictionary.json 30h, forward-returns.json 32h, institutions.json 36h, institutions/managers.json 36h, institutions/stocks.json 36h, warm/institutions/_state/state.json.gz 36h, thesis-engine.json 36h, thesis-state-v2.json.gz 36h, wl-engines.json 37h, wl-predictions.json 37h, 13f-etf-classes-learned.json 43h, 13f-security-master.json 44h, beaters-learned-weights.json 44h, spx-beaters.json 45h, base-rates.json 45h, treasury-noise.json 46h, options-analytics-iv-history.json 46h, options-analytics.json 46h, data-census.json 46h, market-internals.json 47h, warm/dtcc-fails/agency.json 53h, warm/dtcc-fails/treasury.json 53h, ark-holdings-base.json 53h, warm/katlin/splits.json 55h, cds-desk.json 55h, warm/cds/bank.json.gz 55h, cds-desk-tape.json 55h, cds-desk-history.json 55h, warm/ecb-sup/_last-check.json 55h, warm/ecb-sup/state.json 55h, bottom.json 56h, capitulation-desk.json 56h, fortress.json 56h, dark-pool-weekly.json 56h, dark-pool-weekly/stocks.json 56h, warm/dark-pool-weekly/_state/state.json.gz 56h, finra-short.json 58h, forced-selling-bounce.json 59h, sector-capital-fusion.json 60h, global-flow-desk.json 60h
- `11:18:38` DEAD >=7d (151); crossed the line since the Dec 6 run (2): history/rebalance-eventstudy.json 181h<-justhodl-rebalance-radar, capital-inflows-countries.json 184h<-justhodl-capital-inflows-count
- `11:18:38` ⚠ 2 declared output(s) crossed the 7-day line since the Dec 6 run (Dec 6 crossed: industry-benchmarks, country-risk-premiums, symdir/fred-titles - all write-on-change; the standing dead set is cryptoquant, imf-full, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot): history/rebalance-eventstudy.json<-justhodl-rebalance-radar, capital-inflows-countries.json<-justhodl-capital-inflows-count
- `11:18:38` MISSING objects (24): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom
- `11:18:38` watched outputs (desks, banks, monitors):
- `11:18:38`   data/strength.json: 7.6 h old (4522801 B) -> FRESH
- `11:18:38`   data/leaders.json: 7.5 h old (3090871 B) -> FRESH
- `11:18:38`   data/stock-volatility.json: 7.2 h old (2776758 B) -> FRESH
- `11:18:38`   data/campaign-scan.json: 7.2 h old (2443350 B) -> FRESH
- `11:18:38`   data/etf-true-flows.json: 19.4 h old (1106742 B) -> FRESH
- `11:18:39`   data/ici-flows.json: 374.2 h old (32177 B) -> DEAD
- `11:18:39`   data/13f-book.json: 18.7 h old (2438771 B) -> FRESH
- `11:18:39`   data/warm/polygon-full/eod/manifest.json: 8.1 h old (1456 B) -> FRESH
- `11:18:39`   data/warm/factor-book/manifest.json: 8.3 h old (20674 B) -> FRESH
- `11:18:39`   data/warm/history-book/manifest.json: 8.1 h old (11540 B) -> FRESH
- `11:18:39`   data/corporate-actions/_state.json: 4.6 h old (66 B) -> FRESH
- `11:18:39`   data/_freshness-monitor.json: 3.3 h old (1108491 B) -> FRESH
- `11:18:39`   _health/fleet.json: 8.8 h old (10809 B) -> FRESH
- `11:18:39`   _health/cadence-manifest.json: 1.6 h old (115925 B) -> FRESH
- `11:18:39`   data/ciss-stress.json: 4.1 h old (4621526 B) -> FRESH
- `11:18:39`   data/ciss-sovereign.json: 4.0 h old (820988 B) -> FRESH
- `11:18:39`   data/10kq-filings.json: 510.2 h old (6573546 B) -> DEAD
- `11:18:40`   data/insider-trades.json: 14.1 h old (2100653 B) -> FRESH
- `11:18:40`   data/regime-map.json: 14.3 h old (219679 B) -> FRESH
- `11:18:40`   data/credit-before-equity.json: 12.7 h old (3217253 B) -> FRESH
- `11:18:40`   data/global-flow-map.json: 59.6 h old (190450 B) -> STALE
- `11:18:40`   data/etf-flows.json: 23.7 h old (91823 B) -> FRESH
- `11:18:40`   data/feed-catalog.json: 460.3 h old (20011493 B) -> DEAD
- `11:18:40`   data/sec-fund-holdings.json: 12.5 h old (55455 B) -> FRESH
- `11:18:40`   data/sec-money-funds.json: 12.5 h old (66339 B) -> FRESH
- `11:18:40`   data/corp-bonds.json: 63.0 h old (9112914 B) -> STALE
- `11:18:40`   data/breadth-thrust.json: 13.5 h old (9645 B) -> FRESH
- `11:18:40`   data/cds-desk.json: 55.3 h old (1443979 B) -> STALE
- `11:18:40`   data/canary-warroom.json: 14.5 h old (186968 B) -> FRESH
- `11:18:41`   data/crisis-canaries.json: 21.8 h old (12882 B) -> FRESH
- `11:18:41`   data/country-risk-premiums.json: 210.2 h old (15825 B) -> DEAD
- `11:18:41`   data/industry-benchmarks.json: 210.2 h old (213012 B) -> DEAD
- `11:18:41`   data/warm/damodaran/manifest.json: 12.0 h old (117702 B) -> FRESH
- `11:18:41`   data/cot-desk.json: 13.1 h old (1684824 B) -> FRESH
- `11:18:41`   data/cftc-deep-view.json: 13.1 h old (12079 B) -> FRESH
- `11:18:41`   data/global-markets.json: 11.5 h old (26035 B) -> FRESH
- `11:18:41`   data/global-sovereign.json: 17.0 h old (35633 B) -> FRESH
- `11:18:41`   data/compound-history.json: 158.0 h old (80092 B) -> STALE
- `11:18:41`   data/dollar-desk.json: 11.4 h old (484833 B) -> FRESH
- `11:18:42`   data/capital-inflows-countries.json: 183.6 h old (338450 B) -> DEAD
- `11:18:42`   data/world-data/index.json: 126.6 h old (5169 B) -> STALE
- `11:18:42`   data/warm/us-eod/manifest.json: 8.6 h old (1515 B) -> FRESH
- `11:18:42`   data/institutions.json: 35.9 h old (517621 B) -> STALE
- `11:18:42`   data/warm/etf-bank/manifest.json: 23.5 h old (2942 B) -> FRESH
- `11:18:42`   data/etf-universe.json: 23.1 h old (432199 B) -> FRESH
- `11:18:42`   data/warm/13f-harvest/manifest.json: 1.9 h old (1517 B) -> FRESH
- `11:18:42` ⚠   data/equity-research.json: missing
- `11:18:42`   data/warm/imf-full/manifest.json: 335.9 h old (462 B) -> DEAD
- `11:18:42`   data/buyback-scanner.json: 167.3 h old (76039 B) -> STALE
- `11:18:42`   data/index-inclusion.json: 166.3 h old (5563 B) -> STALE
- `11:18:42`   data/whales.json: 166.1 h old (735462 B) -> STALE
- `11:18:43`   portfolio/risk.json: 11.6 h old (44521 B) -> FRESH
- `11:18:43`   portfolio/snapshot.json: 1236.6 h old (641201 B) -> DEAD
- `11:18:43`   data/cryptoquant-onchain.json: 302.2 h old (200387 B) -> DEAD
- `11:18:43`   data/cq-feed.json: 96.4 h old (17139 B) -> STALE
- `11:18:43`   data/sec-cik-ticker-map.json: 119.1 h old (149624 B) -> STALE
- `11:18:43`   data/corporate-actions-index.json: 4.6 h old (1125510 B) -> FRESH
- `11:18:43`   data/warm/sec-ratios/manifest.json: 4.1 h old (4625 B) -> FRESH
- `11:18:43`   data/fails-to-deliver.json: 3.6 h old (312212 B) -> FRESH
- `11:18:43`   data/plumbing-gauges.json: 14.9 h old (2427949 B) -> FRESH
- `11:18:43`   data/symdir/fred-titles.json: 0.2 h old (518255 B) -> FRESH
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through Dec 6

- `11:18:44` data/warm/fmp/manifest.json (11.6 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:18:44` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:18:44` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 2 | dlq {} | sns_sent True telegram_sent False
- `11:18:44`   alert: {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 5, "errors": 0, "throttles": 4, "error_rate_pct": 0.0}
- `11:18:44`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3056, "inflight": 0, "total": 3056}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:18:44` data/ciss-research/sovereign: 19 object(s) | newest world-state.json 4.0 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 355.7 h
- `11:18:44` data/repo-market: 2 object(s) | newest repo-market-history.json 13.4 h | oldest repo-market.json 13.4 h
- `11:18:44` data/dealer: 60 object(s)+ | newest 6641240070bc3651803f567a56464de2360f3fcade8cd5f772 61.7 h | oldest migration.json 1895.0 h
- `11:18:44` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2707.0 h
- `11:18:44` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2975.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:18:44` control 59.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:18:44` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
## I. statement-source-refresh journal of the Dec 6 red run (47710361073) - read-only

- `11:18:45` run 47710361073: journal status failed | started 2026-12-06T22:29:35.284593+00:00 | captures 1465 | source_errors 3 | error_type ValueError | universe {"bytes": 3152916, "key": "***.bin", "sha256": "***"}
- `11:18:45`   stable/balance-sheet-statement limit=5 period=annual symbol=INTU -> RuntimeError | status failed | http 429 | requested 2026-12-06T22:45:33.832595+00:00 | ratelimit None/None reset None
- `11:18:45`   stable/cash-flow-statement limit=5 period=annual symbol=INTU -> RuntimeError | status failed | http 429 | requested 2026-12-06T22:45:34.510663+00:00 | ratelimit None/None reset None
- `11:18:45`   stable/income-statement limit=9 period=quarter symbol=INTU -> RuntimeError | status failed | http 429 | requested 2026-12-06T22:45:34.917670+00:00 | ratelimit None/None reset None
- `11:18:45` ✅ read-only; nothing changed, nothing released, nothing re-invoked

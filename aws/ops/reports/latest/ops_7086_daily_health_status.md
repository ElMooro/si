# ops 7086 - daily health status 2026-11-30 (governor status + caps + events since ops 7036, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control; Monday, month-end; read-only)

**Status:** success  
**Duration:** 14.5s  
**Finished:** 2026-11-30T11:19:54+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | baseline_usd_day | bottom_age_h | breadth-thrust_age_h | budget_actual | budget_forecast | cadence-manifest_age_h | campaign-scan_age_h | canary-grid_age_h | canary-warroom_age_h | cap | capital-inflows-countries_age_h | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-all-cache_age_h | cftc-deep-view_age_h | ciss-dollar-shortage_age_h | ciss-sovereign-history_age_h | ciss-sovereign-world_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | compound-signals_age_h | corp-bonds_age_h | corporate-actions__state_age_h | cot-desk_age_h | cot-desk_state_age_h | cot-extremes_age_h | cot-feed_age_h | country-risk-premiums_age_h | credit-before-equity-funds_age_h | credit-before-equity_age_h | credit_credit-before-equity-history_age_h | crisis-canaries_age_h | crypto-cot_age_h | delta_objects | dollar-desk_age_h | dollar-desk_state_age_h | dollar-radar_age_h | engines_fresh | engines_missed_two_slots | equity-risk-premium_age_h | etf-flows_age_h | etf-true-flows_age_h | etf-universe_age_h | etf-universe_funds_age_h | eva-spread_age_h | events_since_7036 | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | gf-value_age_h | global-flow-map_age_h | global-markets-desk_age_h | global-markets_age_h | global-markets_state_age_h | global-sovereign-history_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | industry-benchmarks_age_h | insider-trades_age_h | institutions_age_h | institutions_managers_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | options-flow-scanner_age_h | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | providers_mof_weekly-securities_age_h | regime-map-prev_age_h | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-fund-holdings_age_h | sec-money-funds_age_h | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength-wide_age_h | strength_age_h | trade-map_age_h | version | versioning | warm_13f-harvest_manifest_age_h | warm_bis_xru_latest-summary_age_h | warm_cftc_history_manifest_age_h | warm_damodaran_manifest_age_h | warm_etf-bank_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_institutions__state_state.gz_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-datasets_manifest_age_h | warm_us-eod_manifest_age_h | warroom-history_age_h | world-index_age_h | world-list_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 342.2 | 18.7 | 3.3 | 0 | 7.09 | 55.5 | 13.5 | 250.666 | 255.444 | 5.8 | 7.2 | 19.8 | 14.5 | 600.0 | 15.6 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 55.3 | 13.4 | 13.1 | 4.1 | 4.1 | 4.1 | 4.1 | 4.1 | 230.1 | 62.1 | 63.0 | 4.6 | 13.1 | 13.1 | 13.1 | 13.3 | 42.2 | 12.7 | 12.7 | 12.7 | 21.8 | 13.3 | 79082 | 11.4 | 11.4 | 16.1 | 637 | 91 | 42.2 | 23.7 | 19.4 | 5.9 | 5.9 | 10.6 | 0 | 292.3 | 8.8 | clear | clear | 13.3 | 59.7 | 11.5 | 11.5 | 11.5 | 17.1 | 17.1 | 3 | 206.2 | 42.2 | 14.2 | 6.9 | 6.9 | 7.5 | symdir $6.96; polygon-bank $6.10; eia-bank $4.25; worldbank-full $3.35; feed-catalog $2.42; research-backtest $2.31 | enforce | 8.8 | None | 250.67 | 0 | 13.3 | 158 | 1005 | 24 | 209 | 1396 | 261.49 | 73.3 | 14.3 | 14.3 | 362.9 | 61.7 | 8.8 | 13.5 | 4.1 | 2026-11-25 4.07; 2026-11-26 4.17; 2026-11-27 4.35; 2026-11-28 4.29 | 12.5 | 12.5 | NORMAL | 2026-11-02T15:44:47.324976+00:00 | 7.2 | 2026-11-29 | 1321.592 | None | none | 7.6 | 7.7 | 14.7 | 1.6.1 | None | 1.9 | 13.7 | 13.6 | 12.0 | 6.3 | 8.4 | 8.1 | 6.9 | 8.2 | 12.5 | 8.6 | 14.5 | 14.1 | 14.1 |

## Log
## A. governor status

- `11:19:42` version 1.6.1 mode enforce stage NORMAL since 2026-11-02T15:44:47.324976+00:00
- `11:19:42` cap $600.0 (budget) | budget limit $600.0 actual $250.666 forecast $255.444
- `11:19:42` thresholds: {"baseline_usd_day": 7.09, "brake_at": 542.53, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 0.53, "freeze_at": 582.53, "freeze_line_floored": false, "frozen_eom": 258.14, "lag_buffer": 7.09, "mtd": 250.67, "projected_eom": 261.49, "reserve": 17.47, "residual_usd_day": 0.73, "sources": {"budget_actual": 250.666, "ce_mtd": 250.6658}}
- `11:19:42` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:19:42` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:19:42` anomaly held (ANOM): none
- `11:19:42` fuse: {"checked_at": "2026-11-30T11:07:37.802843+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.56, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-apac-leadlag", 0.36], ["justhodl-cycle-features", 0.05], ["justhodl-cq-feed", 0.05], ["justhodl-signal-scorecard", 0.02], ["justhodl-earnings-sentiment", 0.02], ["justhodl-sdmx-walker", 0.02], ["justhodl-episode-reference", 0.01], ["justhodl-regime-anomaly", 0.01]]}
- `11:19:42` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 20 functions ran, fleet $0.56/day; month-to-date top: justhodl-symdir $6.96, justhodl-polygon-bank $6.10, justhodl-eia-bank $4.25"], "mode": "enforce", "mtd": 250.67, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.09, "brake_at": 542.52, "budget_forecast": 255.444, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 0.54, "freeze_at": 582.52, "freeze_line_floored": false, "frozen_eom": 258.14, "lag_buffer": 7.09, "mtd": 250.67, "projected_eom": 261.55, "reserve": 17.48, "residual_source": "min7", "residual_usd_day": 0.73, "sources": {"budget_a
- `11:19:42` cadence sentinel: {"checked": 851, "checked_at": "2026-11-30T00:07:37.701734+00:00", "day": "2026-11-30", "errors": [], "violators": []} | fixed entries: 0
- `11:19:42` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {}, "month": "2026-11", "suspects": {}}
- `11:19:42` meter: {"active": 20, "daily": {"2026-11-16": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.000104], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 4.1e-05], "benzinga-news-agent": [3.0, 3e-05], "bls-employment-api-v2": [1.0, 3.7e-05], "bls-labor-agent": [6.0, 0.000293], "bond-indices-agent": [7.0, 0.00039], "census-economic-agent": [6.0, 0.000287], "cftc-futures-positioning-agent": [7.0, 0.003776], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.4e-05], "daily-liquidity-report": [1.0, 8.4e-05], "dollar-strength-agent": [7.0, 0.000607], "eia-energy-agent": [1.0, 5.8e-05], "enhanced-repo-agent": [8.0, 7.8e-05], "fedliquidityapi": [9.0
- `11:19:42` storage: day 2026-11-29 | versioning None | warn_days None | trip_days None
- `11:19:42` storage last assessment: {"day": "2026-11-28", "delta_gb": 7.42, "delta_objects": 79082, "delta_pct": 0.56, "gb": 1321.592, "level": null, "objects": 10842099, "prev": "2026-11-27", "prev_gb": 1314.173, "reason": "growth +7.4 GB (+0.6%), +79082 objects over 2026-11-28"}
- `11:19:42` S3 $/day (storage.s3_usd): {"2026-11-15": 7.0286, "2026-11-16": 3.9717, "2026-11-17": 7.2245, "2026-11-18": 4.0734, "2026-11-19": 7.3582, "2026-11-20": 4.4508, "2026-11-21": 6.1709, "2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545, "2026-11-28": 4.2918}
- `11:19:42` S3 line, last 8 days: 2026-11-21 $6.17, 2026-11-22 $3.49, 2026-11-23 $3.45, 2026-11-24 $3.84, 2026-11-25 $4.07, 2026-11-26 $4.17, 2026-11-27 $4.35, 2026-11-28 $4.29  (Nov 22-27: 3.49 / 3.45 / 3.84 / 4.07 / 4.17 / 4.35 - creeping with the fleet's growth; the $7 days are gone since the history book went write-if-changed)
- `11:19:42` service spend 2026-11-25: total $6.87 | Amazon Simple Storage Service $4.07, AWS Lambda $1.94, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:19:42` service spend 2026-11-26: total $7.11 | Amazon Simple Storage Service $4.17, AWS Lambda $2.06, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:19:42` service spend 2026-11-27: total $7.27 | Amazon Simple Storage Service $4.35, AWS Lambda $2.06, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:19:42` service spend 2026-11-28: total $6.95 | Amazon Simple Storage Service $4.29, AWS Lambda $1.81, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.08
- `11:19:42` storage fuse advanced: day 2026-11-29 (was 2026-11-28 at the Nov 29 run)
- `11:19:42` object delta for 2026-11-28: +79082 (Nov 21-27: +99,943 / +81,712 / +89,738 / +124,779 / +82,373 / +125,163 / +73,742 - the two +100k days were build-session days; Nov 28-29 carried the COT desk + Global Markets 2.0 sessions, Nov 29-30 the Dollar/world/EOD/institutional sessions)
- `11:19:42` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:19:42` storage_selftest live days: {"2026-11-24": {"gb": 1289.257, "objects": 10481739}, "2026-11-25": {"gb": 1296.207, "objects": 10564112}, "2026-11-26": {"gb": 1305.568, "objects": 10689275}, "2026-11-27": {"gb": 1314.173, "objects": 10763017}, "2026-11-28": {"gb": 1321.592, "objects": 10842099}}
- `11:19:42` storage_selftest live partial: {}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:19:42` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:19:42` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:19:42` month-to-date top 25: symdir $6.96, polygon-bank $6.10, eia-bank $4.25, worldbank-full $3.35, feed-catalog $2.42, research-backtest $2.31, bank-histories $1.64, causality-scanner $1.62, signal-genealogy $1.05, data-census $1.04, fmp-walker $0.98, thesis-engine $0.77, katlin $0.75, tradingview $0.73, wl-engines $0.67, fmp-bank $0.64, predictability $0.62, bank-factors $0.61, stock-screener $0.61, bottom $0.61
## C. governor event records since ops 7036 (2026-11-29 11:17 UTC) and the relay marker

- `11:19:43` event records since the Nov 29 run: 0 | kinds {} | newest -
- `11:19:43` relay marker 362.9 h old: 3 relayed keys | {"last_key": "***.868478Z-error-storm.json", "updated": "2026-11-15T08:24:57.422562Z", "issues_opened": 1}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:19:43` manifest 2026-11-30T06:12:15.381899+00:00: 797 engines, 1396 declared data/ keys
- `11:19:47` outputs by tier: {'DEAD': 158, 'FRESH': 1005, 'STALE': 209, 'MISSING': 24} (Sun Nov 29, ops 7036: fresh 973, stale 215, dead 160, missing 24 of 1,372; Sat Nov 28: 1118 / 68 / 156 / 24; a Monday 11 UTC reads like a Sunday - the weekday desks have not run since Friday's close)
- `11:19:47` SILENT engines - ALL outputs 54 h - 7 d old (Sun: 24, Sat: 37, Fri: 40; a Monday 11 UTC adds the Friday-close desks that are now past 54 h, so 60-120 is the expected shape): 91
- `11:19:47`   imf-full: 2 output(s) 168-168 h
- `11:19:47`   buyback-scanner: 1 output(s) 167-167 h
- `11:19:47`   index-inclusion: 1 output(s) 166-166 h
- `11:19:47`   whales: 1 output(s) 166-166 h
- `11:19:47`   methodology-scout: 3 output(s) 153-153 h
- `11:19:47`   nyfed-dealer-survey: 1 output(s) 139-139 h
- `11:19:47`   inventory-drawdown: 1 output(s) 132-132 h
- `11:19:47`   analyst-consensus: 1 output(s) 72-72 h
- `11:19:47`   short-pressure: 1 output(s) 71-71 h
- `11:19:47`   self-improvement: 1 output(s) 71-71 h
- `11:19:47`   esi: 2 output(s) 71-71 h
- `11:19:47`   coffee-can: 2 output(s) 70-70 h
- `11:19:47`   digest-trends-ai: 2 output(s) 70-70 h
- `11:19:47`   price-redundancy: 2 output(s) 70-70 h
- `11:19:47`   fundamentals-engine: 1 output(s) 70-70 h
- `11:19:47`   asset-discovery: 1 output(s) 70-70 h
- `11:19:47`   brain-compiler: 1 output(s) 70-70 h
- `11:19:47`   political-trades: 1 output(s) 70-70 h
- `11:19:47`   term-premium: 1 output(s) 70-70 h
- `11:19:47`   pm-decision: 2 output(s) 69-69 h
- `11:19:47`   global-liquidity: 2 output(s) 69-69 h
- `11:19:47`   strategist: 1 output(s) 69-69 h
- `11:19:47`   sellside-views: 1 output(s) 69-69 h
- `11:19:47`   earnings-nlp: 1 output(s) 69-69 h
- `11:19:47`   premortem-engine: 2 output(s) 68-68 h
- `11:19:47`   convexity-scorer: 1 output(s) 68-68 h
- `11:19:47`   failure-library: 1 output(s) 68-68 h
- `11:19:47`   bank-stress: 2 output(s) 68-68 h
- `11:19:47`   repo-lending: 1 output(s) 67-67 h
- `11:19:47`   chart-vision: 1 output(s) 67-67 h
- `11:19:47`   auction-grader: 1 output(s) 67-67 h
- `11:19:47`   auction-tail: 1 output(s) 67-67 h
- `11:19:47`   warroom-weights: 3 output(s) 66-66 h
- `11:19:47`   naaim: 1 output(s) 66-66 h
- `11:19:47`   polygon-options-flow: 2 output(s) 64-64 h
- `11:19:47`   trade-tickets: 1 output(s) 64-64 h
- `11:19:47`   auction-desk: 7 output(s) 64-64 h
- `11:19:47`   bond-warroom: 3 output(s) 64-64 h
- `11:19:47`   powell-pivot: 1 output(s) 63-63 h
- `11:19:47`   streaming-fanout: 9 output(s) 63-63 h
- `11:19:47`   corp-bonds: 1 output(s) 63-63 h
- `11:19:47`   cross-asset-regime: 2 output(s) 63-63 h
- `11:19:47`   dealer-gex: 2 output(s) 63-63 h
- `11:19:47`   capex-pulse: 2 output(s) 63-63 h
- `11:19:47`   tiingo-news: 1 output(s) 63-63 h
- `11:19:47`   trend-reversal: 2 output(s) 62-62 h
- `11:19:47`   crypto-etf-arb: 1 output(s) 62-62 h
- `11:19:47`   prediction-snapshotter: 1 output(s) 62-62 h
- `11:19:47`   sector-flow-state: 1 output(s) 62-62 h
- `11:19:47`   13f-price-divergence: 1 output(s) 62-62 h
- `11:19:47`   consensus-bottom: 1 output(s) 62-62 h
- `11:19:47`   live-pulse: 2 output(s) 62-62 h
- `11:19:47`   pnl-tracker: 2 output(s) 62-62 h
- `11:19:47`   shadow-lab: 1 output(s) 62-62 h
- `11:19:47`   ma200-reclaim: 2 output(s) 62-62 h
- `11:19:47`   master-ranker: 1 output(s) 62-62 h
- `11:19:47`   squeeze-fuel: 1 output(s) 62-62 h
- `11:19:47`   cds-proxy: 1 output(s) 62-62 h
- `11:19:47`   commodity-curves: 1 output(s) 62-62 h
- `11:19:47`   factor-returns: 2 output(s) 61-61 h
- `11:19:47`   accumulation-radar: 2 output(s) 61-61 h
- `11:19:47`   options-gamma: 1 output(s) 61-61 h
- `11:19:47`   polygon-today: 2 output(s) 61-61 h
- `11:19:47`   spx-ma: 1 output(s) 61-61 h
- `11:19:47`   fifx-vol-migration: 2 output(s) 61-61 h
- `11:19:47`   dix: 2 output(s) 61-61 h
- `11:19:47`   liquidity-profile: 1 output(s) 61-61 h
- `11:19:47`   sp500: 2 output(s) 61-61 h
- `11:19:47`   readthrough: 2 output(s) 61-61 h
- `11:19:47`   global-macro: 1 output(s) 61-61 h
- `11:19:47`   usd-funding: 1 output(s) 61-61 h
- `11:19:47`   implied-prob: 1 output(s) 61-61 h
- `11:19:47`   leading-markets: 2 output(s) 61-61 h
- `11:19:47`   earnings-confluence: 1 output(s) 61-61 h
- `11:19:47`   event-study: 1 output(s) 61-61 h
- `11:19:47`   historical-analogs: 1 output(s) 61-61 h
- `11:19:47`   cross-asset-rv: 2 output(s) 61-61 h
- `11:19:47`   scarcity-radar: 1 output(s) 61-61 h
- `11:19:47`   vix-curve: 2 output(s) 60-60 h
- `11:19:47`   crisis-knowledge-base: 1 output(s) 60-60 h
- `11:19:47` engines with at least one output < 30 h: 637 of 797 (Sun: 619 of 787; Fri: 688 of 785; the manifest grew to 933 engines overnight)
- `11:19:47` STALE 30h-7d (209), youngest 40: symbol-dictionary.json 30h, forward-returns.json 32h, warm/cftc/history/markets.json 34h, thesis-engine.json 36h, thesis-state-v2.json.gz 36h, wl-engines.json 37h, wl-predictions.json 37h, industry-benchmarks.json 42h, country-risk-premiums.json 42h, equity-risk-premium.json 42h, beaters-learned-weights.json 44h, spx-beaters.json 45h, base-rates.json 45h, treasury-noise-history.json 46h, treasury-noise.json 46h, options-analytics-iv-history.json 46h, options-analytics.json 46h, market-internals.json 47h, warm/dtcc-fails/agency.json 53h, warm/dtcc-fails/treasury.json 53h, ark-holdings-base.json 53h, warm/katlin/splits.json 55h, cds-desk.json 55h, warm/cds/bank.json.gz 55h, cds-desk-tape.json 55h, cds-desk-history.json 55h, warm/ecb-sup/_last-check.json 55h, warm/ecb-sup/state.json 55h, bottom.json 56h, capitulation-desk.json 56h, gdelt-news.json 56h, fortress.json 56h, finra-short.json 58h, forced-selling-bounce.json 59h, sector-capital-fusion.json 60h, global-flow-desk.json 60h, resilience.json 60h, warm/treasury-par/curve.json.gz 60h, treasury-rehypo-history.json 60h, treasury-rehypo-long.json 60h
- `11:19:47` DEAD >=7d (158); crossed the line since the Nov 29 run (0): 
- `11:19:47` MISSING objects (24): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom
- `11:19:47` watched outputs (desks, banks, monitors):
- `11:19:47`   data/strength.json: 7.7 h old (4479263 B) -> FRESH
- `11:19:47`   data/strength-wide.json: 7.6 h old (2126293 B) -> FRESH
- `11:19:47`   data/leaders.json: 7.5 h old (3099985 B) -> FRESH
- `11:19:47`   data/bottom.json: 55.5 h old (2308059 B) -> STALE
- `11:19:47`   data/stock-volatility.json: 7.2 h old (2784409 B) -> FRESH
- `11:19:47`   data/campaign-scan.json: 7.2 h old (2338675 B) -> FRESH
- `11:19:48`   data/etf-true-flows.json: 19.4 h old (1107436 B) -> FRESH
- `11:19:48`   data/ici-flows.json: 206.2 h old (32177 B) -> DEAD
- `11:19:48`   data/13f-book.json: 18.7 h old (2438690 B) -> FRESH
- `11:19:48`   data/warm/polygon-full/eod/manifest.json: 8.2 h old (1456 B) -> FRESH
- `11:19:48`   data/warm/factor-book/manifest.json: 8.4 h old (20391 B) -> FRESH
- `11:19:48`   data/warm/history-book/manifest.json: 8.1 h old (11957 B) -> FRESH
- `11:19:48`   data/corporate-actions/_state.json: 4.6 h old (66 B) -> FRESH
- `11:19:48`   data/_freshness-monitor.json: 3.3 h old (1201146 B) -> FRESH
- `11:19:48`   _health/fleet.json: 8.8 h old (10884 B) -> FRESH
- `11:19:48`   _health/cadence-manifest.json: 5.8 h old (114941 B) -> FRESH
- `11:19:48`   data/ciss-stress.json: 4.1 h old (4619416 B) -> FRESH
- `11:19:48`   data/ciss-sovereign.json: 4.1 h old (820775 B) -> FRESH
- `11:19:48`   data/ciss-sovereign-world.json: 4.1 h old (752050 B) -> FRESH
- `11:19:48`   data/ciss-dollar-shortage.json: 4.1 h old (1020868 B) -> FRESH
- `11:19:49`   data/ciss-sovereign-history.json: 4.1 h old (2333929 B) -> FRESH
- `11:19:49`   data/10kq-filings.json: 342.2 h old (6573546 B) -> DEAD
- `11:19:49`   data/insider-trades.json: 14.2 h old (2072574 B) -> FRESH
- `11:19:49`   data/regime-map.json: 14.3 h old (218550 B) -> FRESH
- `11:19:49`   data/regime-map-prev.json: 14.3 h old (27268 B) -> FRESH
- `11:19:49`   data/credit-before-equity.json: 12.7 h old (3213774 B) -> FRESH
- `11:19:49`   credit/credit-before-equity-history.json: 12.7 h old (126519 B) -> FRESH
- `11:19:49`   data/global-flow-map.json: 59.7 h old (187947 B) -> STALE
- `11:19:49`   data/etf-flows.json: 23.7 h old (101470 B) -> FRESH
- `11:19:49`   data/feed-catalog.json: 292.3 h old (20011493 B) -> DEAD
- `11:19:49`   data/sec-fund-holdings.json: 12.5 h old (53682 B) -> FRESH
- `11:19:49`   data/sec-money-funds.json: 12.5 h old (65310 B) -> FRESH
- `11:19:49`   data/warm/sec-datasets/manifest.json: 12.5 h old (117229 B) -> FRESH
- `11:19:49`   data/credit-before-equity-funds.json: 12.7 h old (6377757 B) -> FRESH
- `11:19:49`   data/corp-bonds.json: 63.0 h old (8940054 B) -> STALE
- `11:19:50`   data/breadth-thrust.json: 13.5 h old (9648 B) -> FRESH
- `11:19:50`   data/cds-desk.json: 55.3 h old (1448925 B) -> STALE
- `11:19:50`   data/providers/mof/weekly-securities.json: 73.3 h old (187498 B) -> STALE
- `11:19:50`   data/canary-warroom.json: 14.5 h old (184502 B) -> FRESH
- `11:19:50`   data/warroom-history.json: 14.5 h old (79020 B) -> FRESH
- `11:19:50`   data/canary-grid.json: 19.8 h old (30285 B) -> FRESH
- `11:19:50`   data/crisis-canaries.json: 21.8 h old (12966 B) -> FRESH
- `11:19:50`   data/country-risk-premiums.json: 42.2 h old (15825 B) -> STALE
- `11:19:50`   data/equity-risk-premium.json: 42.2 h old (78806 B) -> STALE
- `11:19:50`   data/industry-benchmarks.json: 42.2 h old (213012 B) -> STALE
- `11:19:50`   data/warm/damodaran/manifest.json: 12.0 h old (115074 B) -> FRESH
- `11:19:50`   data/eva-spread.json: 10.6 h old (147530 B) -> FRESH
- `11:19:51`   data/gf-value.json: 13.3 h old (492988 B) -> FRESH
- `11:19:51`   data/cot-desk.json: 13.1 h old (1664009 B) -> FRESH
- `11:19:51`   data/cot-feed.json: 13.3 h old (33068 B) -> FRESH
- `11:19:51`   data/crypto-cot.json: 13.3 h old (1468 B) -> FRESH
- `11:19:51`   data/cftc-deep-view.json: 13.1 h old (12085 B) -> FRESH
- `11:19:51`   data/cot-extremes.json: 13.1 h old (201 B) -> FRESH
- `11:19:51`   data/cftc-all-cache.json: 13.4 h old (89454 B) -> FRESH
- `11:19:51`   data/warm/cftc/history/manifest.json: 13.6 h old (65208 B) -> FRESH
- `11:19:51`   data/cot-desk/state.json: 13.1 h old (12164 B) -> FRESH
- `11:19:51`   data/global-markets.json: 11.5 h old (26009 B) -> FRESH
- `11:19:51`   data/global-markets-desk.json: 11.5 h old (525849 B) -> FRESH
- `11:19:51`   data/global-sovereign.json: 17.1 h old (34987 B) -> FRESH
- `11:19:51`   data/global-sovereign-history.json: 17.1 h old (12894 B) -> FRESH
- `11:19:51`   data/global-markets/state.json: 11.5 h old (3829 B) -> FRESH
- `11:19:52`   data/compound-history.json: 230.1 h old (79691 B) -> DEAD
- `11:19:52`   data/compound-signals.json: 62.1 h old (1806567 B) -> STALE
- `11:19:52`   data/options-flow-scanner.json: 13.3 h old (16079365 B) -> FRESH
- `11:19:52`   data/dollar-desk.json: 11.4 h old (484638 B) -> FRESH
- `11:19:52`   data/dollar-desk/state.json: 11.4 h old (9636 B) -> FRESH
- `11:19:52`   data/dollar-radar.json: 16.1 h old (1046027 B) -> FRESH
- `11:19:52`   data/warm/bis/xru/latest-summary.json: 13.7 h old (460 B) -> FRESH
- `11:19:52`   data/capital-inflows-countries.json: 15.6 h old (338450 B) -> FRESH
- `11:19:52`   data/trade-map.json: 14.7 h old (256046 B) -> FRESH
- `11:19:52`   data/world-data/index.json: 14.1 h old (5167 B) -> FRESH
- `11:19:52`   data/world-data/list.json: 14.1 h old (444407 B) -> FRESH
- `11:19:52`   data/warm/us-eod/manifest.json: 8.6 h old (994 B) -> FRESH
- `11:19:52`   data/institutions.json: 6.9 h old (518377 B) -> FRESH
- `11:19:52`   data/institutions/managers.json: 6.9 h old (1523280 B) -> FRESH
- `11:19:52`   data/warm/institutions/_state/state.json.gz: 6.9 h old (257577 B) -> FRESH
- `11:19:53`   data/warm/etf-bank/manifest.json: 6.3 h old (2523 B) -> FRESH
- `11:19:53`   data/etf-universe.json: 5.9 h old (426469 B) -> FRESH
- `11:19:53`   data/etf-universe/funds.json: 5.9 h old (1710686 B) -> FRESH
- `11:19:53`   data/warm/13f-harvest/manifest.json: 1.9 h old (1522 B) -> FRESH
- `11:19:53`   data/ici-flows.json: 206.2 h old (32177 B) -> DEAD
- `11:19:53` ⚠   data/equity-research.json: missing
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through 29

- `11:19:53` data/warm/fmp/manifest.json (11.7 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:19:53` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:19:53` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 2 | dlq {} | sns_sent True telegram_sent False
- `11:19:53`   alert: {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 3, "error_rate_pct": 0.0}
- `11:19:53`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3168, "inflight": 0, "total": 3168}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:19:53` data/ciss-research/sovereign: 12 object(s) | newest world-state.json 4.1 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 187.8 h
- `11:19:53` data/repo-market: 2 object(s) | newest repo-market-history.json 13.5 h | oldest repo-market-history.json 13.5 h
- `11:19:54` data/dealer: 60 object(s)+ | newest b19f73d96d6812789e93b0a009c0c2ac59e5e4028e8f9cda5c 61.7 h | oldest migration.json 1727.0 h
- `11:19:54` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2539.0 h
- `11:19:54` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2807.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:19:54` control 52.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:19:54` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
- `11:19:54` ✅ read-only; nothing changed, nothing released, nothing re-invoked

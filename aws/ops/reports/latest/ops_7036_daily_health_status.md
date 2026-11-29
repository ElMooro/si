# ops 7036 - daily health status 2026-11-29 (governor status + caps + events since ops 7006, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control; Sunday; read-only)

**Status:** success  
**Duration:** 6.5s  
**Finished:** 2026-11-29T11:16:57+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | baseline_usd_day | bottom_age_h | breadth-thrust_age_h | budget_actual | budget_forecast | cadence-manifest_age_h | campaign-scan_age_h | canary-grid_age_h | canary-warroom_age_h | cap | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-all-cache_age_h | cftc-deep-view_age_h | ciss-dollar-shortage_age_h | ciss-sovereign-history_age_h | ciss-sovereign-world_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | compound-signals_age_h | corp-bonds_age_h | corporate-actions__state_age_h | cot-desk_age_h | cot-desk_state_age_h | cot-extremes_age_h | cot-feed_age_h | country-risk-premiums_age_h | credit-before-equity-funds_age_h | credit-before-equity_age_h | credit_credit-before-equity-history_age_h | crisis-canaries_age_h | crypto-cot_age_h | delta_objects | engines_fresh | engines_missed_two_slots | equity-risk-premium_age_h | etf-flows_age_h | etf-true-flows_age_h | eva-spread_age_h | events_since_7006 | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | gf-value_age_h | global-flow-map_age_h | global-markets-desk_age_h | global-markets_age_h | global-markets_state_age_h | global-sovereign-history_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | industry-benchmarks_age_h | insider-trades_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | options-flow-scanner_age_h | out_dead | out_fresh | out_missing | out_stale | outputs | projected_eom | providers_mof_weekly-securities_age_h | regime-map-prev_age_h | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-fund-holdings_age_h | sec-money-funds_age_h | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength-wide_age_h | strength_age_h | version | versioning | warm_cftc_history_manifest_age_h | warm_damodaran_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-datasets_manifest_age_h | warroom-history_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 318.1 | 18.7 | 3.3 | 0 | 7.19 | 31.5 | 13.5 | 243.026 | 255.97 | 7.8 | 7.2 | 19.8 | 14.4 | 600.0 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 31.2 | 10.1 | 14.3 | 4.0 | 4.1 | 4.0 | 4.1 | 4.1 | 206.0 | 38.0 | 39.0 | 4.5 | 9.8 | 9.8 | 14.3 | 23.5 | 18.2 | 12.7 | 12.7 | 12.7 | 21.7 | 14.3 | 73742 | 619 | 24 | 18.2 | 23.7 | 19.4 | 10.5 | 0 | 268.3 | 8.8 | clear | clear | 13.2 | 35.6 | 7.6 | 7.6 | 7.6 | 17.0 | 17.0 | 3 | 182.1 | 18.1 | 14.1 | 7.4 | symdir $6.60; polygon-bank $5.87; eia-bank $4.08; worldbank-full $3.35; feed-catalog $2.25; research-backtest $2.22 | enforce | 8.8 | None | 243.03 | 4 | 13.2 | 160 | 973 | 24 | 215 | 1372 | 261.21 | 49.3 | 14.3 | 14.3 | 338.9 | 37.7 | 8.8 | 13.4 | 4.0 | 2026-11-24 3.84; 2026-11-25 4.07; 2026-11-26 4.17; 2026-11-27 4.35 | 12.4 | 12.4 | NORMAL | 2026-11-02T15:44:47.324976+00:00 | 7.1 | 2026-11-28 | 1314.173 | None | none | 7.6 | 7.6 | 1.6.1 | None | 9.8 | 12.0 | 8.3 | 8.1 | 8.1 | 12.4 | 14.4 |

## Log
## A. governor status

- `11:16:52` version 1.6.1 mode enforce stage NORMAL since 2026-11-02T15:44:47.324976+00:00
- `11:16:52` cap $600.0 (budget) | budget limit $600.0 actual $243.026 forecast $255.97
- `11:16:52` thresholds: {"baseline_usd_day": 7.19, "brake_at": 541.88, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 1.53, "freeze_at": 581.88, "freeze_line_floored": false, "frozen_eom": 251.15, "lag_buffer": 7.19, "mtd": 243.03, "projected_eom": 261.21, "reserve": 18.12, "residual_usd_day": 0.61, "sources": {"budget_actual": 243.026, "ce_mtd": 240.4456}}
- `11:16:52` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:16:52` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:16:52` anomaly held (ANOM): none
- `11:16:52` fuse: {"checked_at": "2026-11-29T11:07:37.907783+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.25, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-apac-leadlag", 0.05], ["justhodl-cycle-features", 0.05], ["justhodl-cq-feed", 0.05], ["justhodl-sdmx-walker", 0.03], ["justhodl-signal-scorecard", 0.02], ["justhodl-episode-reference", 0.01], ["justhodl-earnings-sentiment", 0.01], ["justhodl-regime-anomaly", 0.01]]}
- `11:16:52` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 40 functions ran, fleet $0.25/day; month-to-date top: justhodl-symdir $6.60, justhodl-polygon-bank $5.87, justhodl-eia-bank $4.08"], "mode": "enforce", "mtd": 243.03, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.19, "brake_at": 541.87, "budget_forecast": 255.97, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 1.54, "freeze_at": 581.87, "freeze_line_floored": false, "frozen_eom": 251.15, "lag_buffer": 7.19, "mtd": 243.03, "projected_eom": 261.26, "reserve": 18.13, "residual_source": "min7", "residual_usd_day": 0.61, "sources": {"budget_ac
- `11:16:52` cadence sentinel: {"checked": 846, "checked_at": "2026-11-29T00:07:37.722987+00:00", "day": "2026-11-29", "errors": [], "violators": []} | fixed entries: 0
- `11:16:52` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {}, "month": "2026-11", "suspects": {}}
- `11:16:52` meter: {"active": 40, "daily": {"2026-11-15": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [10.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [8.0, 3.9e-05], "benzinga-news-agent": [3.0, 2.9e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [6.0, 0.000312], "bond-indices-agent": [7.0, 0.000518], "census-economic-agent": [6.0, 0.000193], "cftc-futures-positioning-agent": [7.0, 0.002039], "chatgpt-agent-api": [5.0, 0.0], "coinmarketcap-agent": [2.0, 1.1e-05], "daily-liquidity-report": [1.0, 4.9e-05], "dollar-strength-agent": [7.0, 0.000561], "eia-energy-agent": [1.0, 0.000585], "enhanced-repo-agent": [8.0, 5.5e-05], "fedliquidityapi": 
- `11:16:52` storage: day 2026-11-28 | versioning None | warn_days None | trip_days None
- `11:16:52` storage last assessment: {"day": "2026-11-27", "delta_gb": 8.61, "delta_objects": 73742, "delta_pct": 0.66, "gb": 1314.173, "level": null, "objects": 10763017, "prev": "2026-11-26", "prev_gb": 1305.568, "reason": "growth +8.6 GB (+0.7%), +73742 objects over 2026-11-27"}
- `11:16:52` S3 $/day (storage.s3_usd): {"2026-11-14": 3.9307, "2026-11-15": 7.0286, "2026-11-16": 3.9717, "2026-11-17": 7.2245, "2026-11-18": 4.0734, "2026-11-19": 7.3582, "2026-11-20": 4.4508, "2026-11-21": 6.1709, "2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545}
- `11:16:52` S3 line, last 8 days: 2026-11-20 $4.45, 2026-11-21 $6.17, 2026-11-22 $3.49, 2026-11-23 $3.45, 2026-11-24 $3.84, 2026-11-25 $4.07, 2026-11-26 $4.17, 2026-11-27 $4.35  (Nov 14-25: 3.93 / 7.03 / 3.97 / 7.22 / 4.07 / 7.36 / 4.45 / 6.17 / 3.49 / 3.45 / 3.84 / 4.07; the $7 days are gone since the history book went write-if-changed; Nov 26 is the first day with the Nov 26 build session's engines writing)
- `11:16:52` service spend 2026-11-24: total $6.67 | Amazon Simple Storage Service $3.84, AWS Lambda $1.92, AmazonCloudWatch $0.41, AWS Cost Explorer $0.12, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09
- `11:16:52` service spend 2026-11-25: total $6.87 | Amazon Simple Storage Service $4.07, AWS Lambda $1.94, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:16:52` service spend 2026-11-26: total $7.11 | Amazon Simple Storage Service $4.17, AWS Lambda $2.06, AmazonCloudWatch $0.43, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.09
- `11:16:52` service spend 2026-11-27: total $7.27 | Amazon Simple Storage Service $4.35, AWS Lambda $2.06, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:16:52` storage fuse advanced: day 2026-11-28 (was 2026-11-27 at the Nov 28 run)
- `11:16:52` object delta for 2026-11-27: +73742 (Nov 17-20 ran +42-49k/day; Nov 21 +99,943; Nov 22 +81,712; Nov 23 +89,738; Nov 24 +124,779; Nov 25 +82,373; Nov 26 +125,163 - the two big days were the two build-session days)
- `11:16:52` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:16:52` storage_selftest live days: {"2026-11-23": {"gb": 1282.59, "objects": 10356960}, "2026-11-24": {"gb": 1289.257, "objects": 10481739}, "2026-11-25": {"gb": 1296.207, "objects": 10564112}, "2026-11-26": {"gb": 1305.568, "objects": 10689275}, "2026-11-27": {"gb": 1314.173, "objects": 10763017}}
- `11:16:52` storage_selftest live partial: {}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:16:53` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:16:53` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:16:53` month-to-date top 25: symdir $6.60, polygon-bank $5.87, eia-bank $4.08, worldbank-full $3.35, feed-catalog $2.25, research-backtest $2.22, bank-histories $1.62, causality-scanner $1.56, data-census $1.01, signal-genealogy $1.00, fmp-walker $0.93, thesis-engine $0.77, katlin $0.74, tradingview $0.70, wl-engines $0.67, predictability $0.62, fmp-bank $0.62, bottom $0.61, stock-screener $0.61, polygon-options-flow $0.60
## C. governor event records since ops 7006 (2026-11-28 11:17 UTC) and the relay marker

- `11:16:53` event records since the Nov 28 run: 0 | kinds {} | newest -
- `11:16:53` relay marker 338.9 h old: 3 relayed keys | {"last_key": "***.868478Z-error-storm.json", "updated": "2026-11-15T08:24:57.422562Z", "issues_opened": 1}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:16:53` manifest 2026-11-29T03:14:21.387215+00:00: 787 engines, 1372 declared data/ keys
- `11:16:55` outputs by tier: {'DEAD': 160, 'FRESH': 973, 'STALE': 215, 'MISSING': 24} (Sat Nov 28, ops 7006: fresh 1118, stale 68, dead 156, missing 24 of 1,366; Fri Nov 27: 1091 / 89 / 157 / 24)
- `11:16:55` SILENT engines - ALL outputs 54 h - 7 d old (Fri: 40, Thu: 37, the weekly slots past 54 h; a Saturday should read near 35-50 as the Wednesday weekly slots join): 24
- `11:16:55`   bagger-engine: 1 output(s) 167-167 h
- `11:16:55`   strategy-portfolio: 1 output(s) 167-167 h
- `11:16:55`   hiring-velocity: 1 output(s) 167-167 h
- `11:16:55`   provider-window-sentinel: 1 output(s) 165-165 h
- `11:16:55`   ma-target-predictor: 1 output(s) 165-165 h
- `11:16:55`   weekly-ai-review: 1 output(s) 165-165 h
- `11:16:55`   meta-improver: 1 output(s) 157-157 h
- `11:16:55`   signal-halflife: 2 output(s) 149-149 h
- `11:16:55`   fabrication-weekly: 1 output(s) 149-149 h
- `11:16:55`   playbook-engine: 2 output(s) 148-148 h
- `11:16:55`   13f-clone-alpha: 1 output(s) 147-147 h
- `11:16:55`   sec-bulk: 1 output(s) 146-146 h
- `11:16:55`   bis-crossborder: 1 output(s) 145-145 h
- `11:16:55`   seasonality: 1 output(s) 144-144 h
- `11:16:55`   smart-money-13f: 1 output(s) 144-144 h
- `11:16:55`   imf-full: 2 output(s) 144-144 h
- `11:16:55`   buyback-scanner: 1 output(s) 143-143 h
- `11:16:55`   index-inclusion: 1 output(s) 142-142 h
- `11:16:55`   whales: 1 output(s) 142-142 h
- `11:16:55`   methodology-scout: 3 output(s) 129-129 h
- `11:16:55`   nyfed-dealer-survey: 1 output(s) 115-115 h
- `11:16:55`   inventory-drawdown: 1 output(s) 108-108 h
- `11:16:55`   crypto-emergence: 1 output(s) 84-84 h
- `11:16:55`   stock-xray: 1 output(s) 59-59 h
- `11:16:55` engines with at least one output < 30 h: 619 of 787 (Fri: 688 of 785; Thu: 689 of 784; Wed: 690)
- `11:16:55` STALE 30h-7d (215), youngest 40: warm/katlin/splits.json 31h, cds-desk.json 31h, warm/cds/bank.json.gz 31h, cds-desk-tape.json 31h, cds-desk-history.json 31h, warm/ecb-sup/_last-check.json 31h, warm/ecb-sup/state.json 31h, bottom.json 31h, capitulation-desk.json 31h, gdelt-news.json 32h, fortress.json 32h, finra-short.json 34h, forced-selling-bounce.json 35h, sector-capital-fusion.json 36h, global-flow-desk.json 36h, resilience.json 36h, warm/treasury-par/curve.json.gz 36h, treasury-rehypo-history.json 36h, treasury-rehypo-long.json 36h, treasury-rehypo.json 36h, bond-trace.json 36h, finra-aggregate-history-v1.json 36h, trace-bond-prints.json 36h, desk-returns.json 36h, history/institutional-footprint.json 36h, institutional-footprint.json 36h, crisis-knowledge-base.json 36h, vix-curve-history.json 36h, vix-curve.json 36h, scarcity-radar.json 37h, cross-asset-rv-history.json 37h, cross-asset-rv.json 37h, historical-analogs.json 37h, event-study.json 37h, insider-aggregate.json 37h, earnings-confluence.json 37h, leading-markets-history.json 37h, leading-markets.json 37h, implied-prob.json 37h, usd-funding.json 37h
- `11:16:55` DEAD >=7d (160); crossed the line since the Nov 28 run (4): warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json 173h<-justhodl-repo, warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json 173h<-justhodl-repo, _state/ishares-product-map.json 175h<-justhodl-etf-issuer-holdings, ici-flows.json 182h<-justhodl-ici-flows
- `11:16:55` ⚠ 4 declared output(s) crossed the 7-day line since yesterday: warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json<-justhodl-repo, warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json<-justhodl-repo, _state/ishares-product-map.json<-justhodl-etf-issuer-holdings, ici-flows.json<-justhodl-ici-flows
- `11:16:55` MISSING objects (24): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom
- `11:16:55` watched outputs (desks, banks, monitors):
- `11:16:55`   data/strength.json: 7.6 h old (4478372 B) -> FRESH
- `11:16:55`   data/strength-wide.json: 7.6 h old (2126299 B) -> FRESH
- `11:16:55`   data/leaders.json: 7.4 h old (3099847 B) -> FRESH
- `11:16:55`   data/bottom.json: 31.5 h old (2308059 B) -> STALE
- `11:16:55`   data/stock-volatility.json: 7.1 h old (2784414 B) -> FRESH
- `11:16:55`   data/campaign-scan.json: 7.2 h old (2338674 B) -> FRESH
- `11:16:55`   data/etf-true-flows.json: 19.4 h old (1107441 B) -> FRESH
- `11:16:55`   data/ici-flows.json: 182.1 h old (32177 B) -> DEAD
- `11:16:55`   data/13f-book.json: 18.7 h old (2438690 B) -> FRESH
- `11:16:55`   data/warm/polygon-full/eod/manifest.json: 8.1 h old (1456 B) -> FRESH
- `11:16:55`   data/warm/factor-book/manifest.json: 8.3 h old (20391 B) -> FRESH
- `11:16:55`   data/warm/history-book/manifest.json: 8.1 h old (12070 B) -> FRESH
- `11:16:55`   data/corporate-actions/_state.json: 4.5 h old (66 B) -> FRESH
- `11:16:55`   data/_freshness-monitor.json: 3.3 h old (1138709 B) -> FRESH
- `11:16:55`   _health/fleet.json: 8.8 h old (11139 B) -> FRESH
- `11:16:55`   _health/cadence-manifest.json: 7.8 h old (114376 B) -> FRESH
- `11:16:55`   data/ciss-stress.json: 4.1 h old (4620555 B) -> FRESH
- `11:16:55`   data/ciss-sovereign.json: 4.1 h old (820772 B) -> FRESH
- `11:16:55`   data/ciss-sovereign-world.json: 4.0 h old (750004 B) -> FRESH
- `11:16:55`   data/ciss-dollar-shortage.json: 4.0 h old (1021084 B) -> FRESH
- `11:16:55`   data/ciss-sovereign-history.json: 4.1 h old (2333929 B) -> FRESH
- `11:16:55`   data/10kq-filings.json: 318.1 h old (6573546 B) -> DEAD
- `11:16:55`   data/insider-trades.json: 14.1 h old (2082875 B) -> FRESH
- `11:16:55`   data/regime-map.json: 14.3 h old (219591 B) -> FRESH
- `11:16:55`   data/regime-map-prev.json: 14.3 h old (27272 B) -> FRESH
- `11:16:55`   data/credit-before-equity.json: 12.7 h old (3213825 B) -> FRESH
- `11:16:55`   credit/credit-before-equity-history.json: 12.7 h old (125285 B) -> FRESH
- `11:16:55`   data/global-flow-map.json: 35.6 h old (187947 B) -> STALE
- `11:16:55`   data/etf-flows.json: 23.7 h old (101470 B) -> FRESH
- `11:16:55`   data/feed-catalog.json: 268.3 h old (20011493 B) -> DEAD
- `11:16:55`   data/sec-fund-holdings.json: 12.4 h old (53428 B) -> FRESH
- `11:16:55`   data/sec-money-funds.json: 12.4 h old (52219 B) -> FRESH
- `11:16:55`   data/warm/sec-datasets/manifest.json: 12.4 h old (92328 B) -> FRESH
- `11:16:56`   data/credit-before-equity-funds.json: 12.7 h old (6377757 B) -> FRESH
- `11:16:56`   data/corp-bonds.json: 39.0 h old (8940054 B) -> STALE
- `11:16:56`   data/breadth-thrust.json: 13.5 h old (9648 B) -> FRESH
- `11:16:56`   data/cds-desk.json: 31.2 h old (1448925 B) -> STALE
- `11:16:56`   data/providers/mof/weekly-securities.json: 49.3 h old (187498 B) -> STALE
- `11:16:56`   data/canary-warroom.json: 14.4 h old (184709 B) -> FRESH
- `11:16:56`   data/warroom-history.json: 14.4 h old (78408 B) -> FRESH
- `11:16:56`   data/canary-grid.json: 19.8 h old (30285 B) -> FRESH
- `11:16:56`   data/crisis-canaries.json: 21.7 h old (12966 B) -> FRESH
- `11:16:56`   data/country-risk-premiums.json: 18.2 h old (15825 B) -> FRESH
- `11:16:56`   data/equity-risk-premium.json: 18.2 h old (78806 B) -> FRESH
- `11:16:56`   data/industry-benchmarks.json: 18.1 h old (213012 B) -> FRESH
- `11:16:56`   data/warm/damodaran/manifest.json: 12.0 h old (114786 B) -> FRESH
- `11:16:56`   data/eva-spread.json: 10.5 h old (147516 B) -> FRESH
- `11:16:56`   data/gf-value.json: 13.2 h old (493008 B) -> FRESH
- `11:16:56`   data/cot-desk.json: 9.8 h old (1664009 B) -> FRESH
- `11:16:56`   data/cot-feed.json: 23.5 h old (32836 B) -> FRESH
- `11:16:56`   data/crypto-cot.json: 14.3 h old (1458 B) -> FRESH
- `11:16:56`   data/cftc-deep-view.json: 14.3 h old (12085 B) -> FRESH
- `11:16:56`   data/cot-extremes.json: 14.3 h old (201 B) -> FRESH
- `11:16:56`   data/cftc-all-cache.json: 10.1 h old (89454 B) -> FRESH
- `11:16:56`   data/warm/cftc/history/manifest.json: 9.8 h old (66846 B) -> FRESH
- `11:16:56`   data/cot-desk/state.json: 9.8 h old (12164 B) -> FRESH
- `11:16:56`   data/global-markets.json: 7.6 h old (26009 B) -> FRESH
- `11:16:56`   data/global-markets-desk.json: 7.6 h old (526165 B) -> FRESH
- `11:16:56`   data/global-sovereign.json: 17.0 h old (34886 B) -> FRESH
- `11:16:56`   data/global-sovereign-history.json: 17.0 h old (12795 B) -> FRESH
- `11:16:56`   data/global-markets/state.json: 7.6 h old (3829 B) -> FRESH
- `11:16:56`   data/compound-history.json: 206.0 h old (79691 B) -> DEAD
- `11:16:56`   data/compound-signals.json: 38.0 h old (1806567 B) -> STALE
- `11:16:56`   data/options-flow-scanner.json: 13.2 h old (16954928 B) -> FRESH
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25, 26 and 27

- `11:16:56` data/warm/fmp/manifest.json (11.7 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:16:56` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:16:56` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 2 | dlq {} | sns_sent True telegram_sent False
- `11:16:56`   alert: {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 1, "error_rate_pct": 0.0}
- `11:16:56`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3190, "inflight": 0, "total": 3190}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:16:56` data/ciss-research/sovereign: 11 object(s) | newest world-state.json 4.0 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 163.7 h
- `11:16:56` data/repo-market: 2 object(s) | newest repo-market-history.json 13.4 h | oldest repo-market-history.json 13.4 h
- `11:16:56` data/dealer: 60 object(s)+ | newest b19f73d96d6812789e93b0a009c0c2ac59e5e4028e8f9cda5c 37.7 h | oldest migration.json 1703.0 h
- `11:16:56` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2514.9 h
- `11:16:57` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2783.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:16:57` control 51.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:16:57` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
- `11:16:57` ✅ read-only; nothing changed, nothing released, nothing re-invoked

# ops 7150 - daily health status 2026-12-02 (governor status + caps + events since ops 7086, output freshness, FMP hold, fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control; Wednesday, day 2 of December; read-only)

**Status:** success  
**Duration:** 16.6s  
**Finished:** 2026-12-02T11:19:26+00:00  

## Data

| 10kq-filings_age_h | 13f-book_age_h | _freshness-monitor_age_h | anomaly_held | baseline_usd_day | bottom_age_h | breadth-thrust_age_h | budget_actual | budget_forecast | buyback-scanner_age_h | cadence-manifest_age_h | campaign-scan_age_h | canary-grid_age_h | canary-warroom_age_h | cap | capital-inflows-countries_age_h | capped | capstruct_failed_at | capstruct_status | cds-desk_age_h | cftc-all-cache_age_h | cftc-deep-view_age_h | ciss-dollar-shortage_age_h | ciss-sovereign-history_age_h | ciss-sovereign-world_age_h | ciss-sovereign_age_h | ciss-stress_age_h | compound-history_age_h | compound-signals_age_h | corp-bonds_age_h | corporate-actions__state_age_h | cot-desk_age_h | cot-desk_state_age_h | cot-extremes_age_h | cot-feed_age_h | country-risk-premiums_age_h | credit-before-equity-funds_age_h | credit-before-equity_age_h | credit_credit-before-equity-history_age_h | crisis-canaries_age_h | crypto-cot_age_h | delta_objects | dollar-desk_age_h | dollar-desk_state_age_h | dollar-radar_age_h | engines_fresh | engines_missed_two_slots | equity-risk-premium_age_h | etf-flows_age_h | etf-true-flows_age_h | etf-universe_age_h | etf-universe_funds_age_h | eva-spread_age_h | events_since_7086 | feed-catalog_age_h | fleet_age_h | fmp_hold_fmp | fmp_hold_fmp-bank | gf-value_age_h | global-flow-map_age_h | global-markets-desk_age_h | global-markets_age_h | global-markets_state_age_h | global-sovereign-history_age_h | global-sovereign_age_h | held_total | ici-flows_age_h | index-inclusion_age_h | industry-benchmarks_age_h | insider-trades_age_h | institutions_age_h | institutions_managers_age_h | leaders_age_h | meter_top | mode | monitor_age_h | monitor_dlq_visible | mtd | newly_dead | options-flow-scanner_age_h | out_dead | out_fresh | out_missing | out_stale | outputs | portfolio_risk_age_h | portfolio_snapshot_age_h | projected_eom | providers_mof_weekly-securities_age_h | regime-map-prev_age_h | regime-map_age_h | relay_marker_age_h | repo_dealer_newest_h | repo_ofr_newest_h | repo_repo-market_newest_h | repo_sovereign_newest_h | s3_usd_recent | sec-fund-holdings_age_h | sec-money-funds_age_h | stage | stage_since | stock-volatility_age_h | storage_day | storage_last_gb | storage_last_level | storage_live_partial_days | strength-wide_age_h | strength_age_h | trade-map_age_h | version | versioning | warm_13f-harvest_manifest_age_h | warm_bis_xru_latest-summary_age_h | warm_cftc_history_manifest_age_h | warm_damodaran_manifest_age_h | warm_etf-bank_manifest_age_h | warm_factor-book_manifest_age_h | warm_history-book_manifest_age_h | warm_imf-full_manifest_age_h | warm_institutions__state_state.gz_age_h | warm_polygon-full_eod_manifest_age_h | warm_sec-datasets_manifest_age_h | warm_us-eod_manifest_age_h | warroom-history_age_h | whales_age_h | world-index_age_h | world-list_age_h |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 390.2 | 18.7 | 3.3 | 0 | 7.19 | 7.5 | 13.5 | 36.485 | 337.09 | 47.3 | 10.7 | 7.2 | 19.7 | 14.5 | 600.0 | 63.6 | 3 | 2026-10-08T22:00:40.571580+00:00 | failed | 7.3 | 13.4 | 13.1 | 4.0 | 4.1 | 4.0 | 4.1 | 4.1 | 38.1 | 14.1 | 15.0 | 4.6 | 13.1 | 13.1 | 13.1 | 13.2 | 90.2 | 12.7 | 12.7 | 12.7 | 21.8 | 13.3 | 193544 | 11.4 | 11.4 | 16.0 | 712 | 27 | 36.0 | 23.7 | 19.4 | 23.1 | 23.1 | 10.6 | 4 | 340.3 | 8.8 | clear | clear | 13.3 | 11.6 | 11.5 | 11.5 | 11.5 | 17.0 | 17.0 | 3 | 254.2 | 46.3 | 90.2 | 14.1 | 18.6 | 18.6 | 7.5 | worldbank-full $0.32; symdir $0.29; feed-catalog $0.25; polygon-bank $0.24; eia-bank $0.15; research-backtest $0.09 | enforce | 8.8 | None | 36.48 | 7 | 13.2 | 152 | 1159 | 24 | 80 | 1415 | 11.6 | 1116.6 | 255.93 | 121.3 | 14.3 | 14.3 | 23.1 | 14.7 | 8.8 | 13.4 | 4.0 | 2026-11-27 4.35; 2026-11-28 4.29; 2026-11-29 4.29; 2026-11-30 6.80 | 12.5 | 12.5 | NORMAL | 2026-12-01T00:07:37.791633+00:00 | 7.2 | 2026-12-01 | 1342.084 | None | none | 7.6 | 7.6 | 62.7 | 1.6.1 | None | 1.9 | 13.7 | 13.6 | 12.0 | 23.5 | 8.3 | 8.0 | 215.9 | 18.6 | 8.1 | 12.5 | 8.6 | 14.5 | 46.1 | 6.6 | 6.6 |

## Log
## A. governor status

- `11:19:11` version 1.6.1 mode enforce stage NORMAL since 2026-12-01T00:07:37.791633+00:00
- `11:19:11` cap $600.0 (budget) | budget limit $600.0 actual $36.485 forecast $337.09
- `11:19:11` thresholds: {"baseline_usd_day": 7.19, "brake_at": 486.17, "cap": 600.0, "cap_at_risk_even_frozen": false, "days_left": 29.53, "freeze_at": 526.17, "freeze_line_floored": false, "frozen_eom": 100.31, "lag_buffer": 7.19, "mtd": 36.48, "projected_eom": 255.93, "reserve": 73.83, "residual_usd_day": 1.92, "sources": {"budget_actual": 36.485, "ce_mtd": 32.515}}
- `11:19:11` held (stage/lever -> count): {"CAP/lambda": 3}
- `11:19:11` capped (CAP, manual release only): ['justhodl-event-coordinator', 'justhodl-miss-calibrator', 'ofrapi']
- `11:19:11` anomaly held (ANOM): none
- `11:19:11` fuse: {"checked_at": "2026-12-02T11:07:37.798319+00:00", "diffuse": false, "firing": [], "fleet_usd_day": 0.27, "monitor_notified": {"day": "2026-10-16", "fns": ["justhodl-event-coordinator", "justhodl-miss-calibrator"]}, "suspects": {}, "top": [["justhodl-apac-leadlag", 0.05], ["justhodl-cq-feed", 0.05], ["justhodl-cycle-features", 0.04], ["justhodl-signal-scorecard", 0.03], ["justhodl-sdmx-walker", 0.02], ["justhodl-earnings-sentiment", 0.02], ["justhodl-episode-reference", 0.01], ["justhodl-stakes-harvest", 0.01]]}
- `11:19:11` suppress_until: None | last tick: {"decision": "NORMAL", "logs": ["meter: 1.0 h window, 39 functions ran, fleet $0.27/day; month-to-date top: justhodl-worldbank-full $0.32, justhodl-symdir $0.29, justhodl-feed-catalog $0.25"], "mode": "enforce", "mtd": 36.48, "reason": "steady", "thresholds": {"baseline_source": "median14", "baseline_usd_day": 7.19, "brake_at": 486.16, "budget_forecast": 337.09, "budget_limit": 600.0, "cap": 600.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 29.54, "freeze_at": 526.16, "freeze_line_floored": false, "frozen_eom": 100.33, "lag_buffer": 7.19, "mtd": 36.48, "projected_eom": 255.99, "reserve": 73.84, "residual_source": "min7", "residual_usd_day": 1.92, "sources": {"budg
- `11:19:11` cadence sentinel: {"checked": 862, "checked_at": "2026-12-02T00:07:37.842757+00:00", "day": "2026-12-02", "errors": [], "violators": []} | fixed entries: 0
- `11:19:11` anomalies: {"errors_notified": {"day": "2026-11-15", "fns": ["justhodl-fundamental-graphs"]}, "holds": {}, "month": "2026-12", "suspects": {}}
- `11:19:11` meter: {"active": 39, "daily": {"2026-12-01": {"MLPredictor": [1.0, 0.0], "alphavantage-market-agent": [68.0, 0.000123], "alphavantage-technical-analysis": [2.0, 2e-06], "bea-economic-agent": [35.0, 7.7e-05], "benzinga-news-agent": [1.0, 1.2e-05], "bls-employment-api-v2": [1.0, 3.6e-05], "bls-labor-agent": [34.0, 0.001708], "bond-indices-agent": [31.0, 0.002335], "census-economic-agent": [35.0, 0.001096], "cftc-futures-positioning-agent": [5.0, 9.1e-05], "chatgpt-agent-api": [34.0, 7e-06], "coinmarketcap-agent": [2.0, 1.2e-05], "daily-liquidity-report": [1.0, 0.000101], "dollar-strength-agent": [16.0, 0.004053], "eia-energy-agent": [1.0, 0.000276], "enhanced-repo-agent": [37.0, 0.00017], "fedliquid
- `11:19:11` storage: day 2026-12-01 | versioning None | warn_days None | trip_days None
- `11:19:11` storage last assessment: {"day": "2026-11-30", "delta_gb": 10.83, "delta_objects": 193544, "delta_pct": 0.81, "gb": 1342.084, "level": null, "objects": 11145695, "prev": "2026-11-29", "prev_gb": 1331.258, "reason": "growth +10.8 GB (+0.8%), +193544 objects over 2026-11-30"}
- `11:19:11` S3 $/day (storage.s3_usd): {"2026-11-17": 7.2245, "2026-11-18": 4.0734, "2026-11-19": 7.3582, "2026-11-20": 4.4508, "2026-11-21": 6.1709, "2026-11-22": 3.4863, "2026-11-23": 3.4513, "2026-11-24": 3.8432, "2026-11-25": 4.0733, "2026-11-26": 4.1698, "2026-11-27": 4.3545, "2026-11-28": 4.2918, "2026-11-29": 4.2868, "2026-11-30": 6.7961}
- `11:19:11` S3 line, last 8 days: 2026-11-23 $3.45, 2026-11-24 $3.84, 2026-11-25 $4.07, 2026-11-26 $4.17, 2026-11-27 $4.35, 2026-11-28 $4.29, 2026-11-29 $4.29, 2026-11-30 $6.80  (Nov 22-28: 3.49 / 3.45 / 3.84 / 4.07 / 4.17 / 4.35 / 4.29 - flat since Nov 26; the $7 days are gone since the history book went write-if-changed)
- `11:19:11` ⚠ the S3 line is still >= $6.50 on a day after the write-if-changed deploy ([3.4513, 3.8432, 4.0733, 4.1698, 4.3545, 4.2918, 4.2868, 6.7961]) - the $7 days are not gone
- `11:19:11` service spend 2026-11-27: total $7.27 | Amazon Simple Storage Service $4.35, AWS Lambda $2.06, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:19:11` service spend 2026-11-28: total $6.95 | Amazon Simple Storage Service $4.29, AWS Lambda $1.81, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, Amazon DynamoDB $0.08
- `11:19:11` service spend 2026-11-29: total $7.06 | Amazon Simple Storage Service $4.29, AWS Lambda $1.92, AmazonCloudWatch $0.41, AWS Secrets Manager $0.12, Amazon EC2 Container Registry  $0.09, AWS Cost Explorer $0.08
- `11:19:11` service spend 2026-11-30: total $9.53 | Amazon Simple Storage Service $6.80, AWS Lambda $1.91, AmazonCloudWatch $0.40, AWS Secrets Manager $0.11, Amazon DynamoDB $0.09, Amazon EC2 Container Registry  $0.08
- `11:19:11` storage fuse advanced: day 2026-12-01 (was 2026-11-29 at the Nov 30 run)
- `11:19:11` object delta for 2026-11-30: +193544 (Nov 24-28: +124,779 / +82,373 / +125,163 / +73,742 / +79,082 - the +100k days were build-session days; Nov 29-30 carried the Dollar/world/EOD/institutional sessions, Dec 1 the chart-proxy / fleet-deploy session)
- `11:19:11` ⚠ object delta +193544 is above +100k - expected on a build-session day (Nov 29 - Dec 1 all were); a day above +100k with no session means a daily rewriter - a build session's job, Khalid's call
- `11:19:11` storage_selftest ok True | scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"} | live versioning Enabled | live error None
- `11:19:11` storage_selftest live days: {"2026-11-26": {"gb": 1305.568, "objects": 10689275}, "2026-11-27": {"gb": 1314.173, "objects": 10763017}, "2026-11-28": {"gb": 1321.592, "objects": 10842099}, "2026-11-29": {"gb": 1331.258, "objects": 10952151}, "2026-11-30": {"gb": 1342.084, "objects": 11145695}}
- `11:19:11` storage_selftest live partial: {}
## B. meter: month-to-date top engines against the $50 per-engine cap

- `11:19:12` engine cap $50.0/month | overrides {} | held [['justhodl-event-coordinator', 431.7289, '2026-10-20T19:42:48.856487+00:00'], ['justhodl-miss-calibrator', 1551.2815, '2026-10-20T19:42:48.856487+00:00'], ['ofrapi', None, '2026-10-20T20:55:54.358869+00:00']]
- `11:19:12` released: {"justhodl-spend-governor-canary": {"at": "2026-11-03T06:33:34.823234+00:00", "mtd_at_release": 0.0, "reason": "ops 6718: trigger-cap live proof complete"}, "macro-financial-intelligence": {"at": "2026-11-02T16:14:44.475751+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}, "treasury-api": {"at": "2026-11-02T16:14:45.773612+00:00", "mtd_at_release": 0.0, "reason": "ops 6712: Khalid 2026-11-02 'turn these on' (Oct 20 retire-plan hold lifted)"}}
- `11:19:12` month-to-date top 25: worldbank-full $0.32, symdir $0.29, feed-catalog $0.25, polygon-bank $0.24, eia-bank $0.15, research-backtest $0.09, signal-genealogy $0.07, fundamental-census $0.06, causality-scanner $0.06, ecb-deep $0.06, bank-histories $0.06, bottom $0.06, katlin $0.05, data-census $0.04, fmp-walker $0.04, bank-factors $0.04, thesis-engine $0.04, outcome-checker $0.04, institutions $0.03, wl-engines $0.03
## C. governor event records since ops 7086 (2026-11-30 11:19 UTC) and the relay marker

- `11:19:12` event records since the Nov 30 run: 4 | kinds {'.792906Z-anomaly': 1, '.849663Z-anomaly-release': 1, '.791633Z-meter-month-close': 1, '.791633Z-month-close': 1} | newest spend-governor/events/20261201T000737.791633Z-month-close.json (three are known: anomaly Nov 30 16:07, anomaly-release 23:07, month-close Dec 1 00:07 - issues #170-#172)
- `11:19:12` ⚠ 4 governor event record(s) since the Nov 30 run - more than the three issues #170-#172 relayed; the kinds above say which lever moved
- `11:19:12` relay marker 23.1 h old: 3 relayed keys | {"last_key": "***.791633Z-month-close.json", "updated": "2026-12-01T12:11:04.970187Z", "issues_opened": 1}
## D. freshness of declared outputs (HEAD, bucket justhodl-dashboard-live)

- `11:19:12` manifest 2026-12-02T03:31:22.878056+00:00: 804 engines, 1415 declared data/ keys
- `11:19:17` outputs by tier: {'DEAD': 152, 'FRESH': 1159, 'STALE': 80, 'MISSING': 24} (Mon Nov 30, ops 7086: fresh 1005, stale 209, dead 158, missing 24 of 1,396; a Wednesday 11 UTC should read like Sat Nov 28: 1118 / 68 / 156 / 24 - the weekday desks ran Monday and Tuesday night)
- `11:19:17` SILENT engines - ALL outputs 54 h - 7 d old (Mon Nov 30: 91 with the Friday-close desks; Sun: 24, Sat: 37, Fri: 40; a Wednesday should read 25-45): 27
- `11:19:17`   naaim: 1 output(s) 114-114 h
- `11:19:17`   liquidity-profile: 1 output(s) 109-109 h
- `11:19:17`   gdelt-sentiment: 1 output(s) 104-104 h
- `11:19:17`   base-rates: 1 output(s) 93-93 h
- `11:19:17`   spx-beaters: 1 output(s) 93-93 h
- `11:19:17`   beaters-grader: 1 output(s) 92-92 h
- `11:19:17`   forward-returns: 1 output(s) 80-80 h
- `11:19:17`   symbol-dictionary: 1 output(s) 78-78 h
- `11:19:17`   xbrl-fundamentals: 2 output(s) 77-77 h
- `11:19:17`   spx-history: 1 output(s) 75-75 h
- `11:19:17`   alpha-calibrator: 2 output(s) 74-74 h
- `11:19:17`   gsi-calibrator: 1 output(s) 74-74 h
- `11:19:17`   jsi-calibrator: 1 output(s) 74-74 h
- `11:19:17`   gsi-horizons: 1 output(s) 74-74 h
- `11:19:17`   signal-orthogonality: 1 output(s) 74-74 h
- `11:19:17`   edge-discovery: 2 output(s) 72-72 h
- `11:19:17`   families-feed: 1 output(s) 72-72 h
- `11:19:17`   portwatch: 2 output(s) 72-72 h
- `11:19:17`   bagger-engine: 1 output(s) 71-71 h
- `11:19:17`   strategy-portfolio: 1 output(s) 71-71 h
- `11:19:17`   hiring-velocity: 1 output(s) 71-71 h
- `11:19:17`   provider-window-sentinel: 1 output(s) 69-69 h
- `11:19:17`   ma-target-predictor: 1 output(s) 69-69 h
- `11:19:17`   weekly-ai-review: 1 output(s) 69-69 h
- `11:19:17`   capital-inflows-countries: 1 output(s) 64-64 h
- `11:19:17`   trade-map: 1 output(s) 63-63 h
- `11:19:17`   meta-improver: 1 output(s) 61-61 h
- `11:19:17` engines with at least one output < 30 h: 712 of 804 (Mon Nov 30: 637 of 797 with 933 engines; Fri Nov 27: 688 of 785)
- `11:19:17` STALE 30h-7d (80), youngest 40: methodology-gaps.json 33h, methodology-kb.json 33h, source-intel.json 33h, fabric-events.json 35h, signal-fabric.json 35h, feature-bus.json 35h, fund-owners.json 35h, fund-owners/funds.json 35h, fund-owners/stocks.json 35h, warm/fund-owners/_state/state.json.gz 35h, equity-risk-premium.json 36h, warm/cftc/history/markets.json 38h, compound-history.json 38h, dark-pool-weekly/stocks.json 42h, equity-ftd.json 44h, sellside-views.json 45h, whales.json 46h, index-inclusion.json 46h, buyback-scanner.json 47h, warm/imf-full/_state/state.json 47h, smart-money-13f.json 48h, seasonality.json 48h, bis-crossborder.json 49h, fundgraph/symdir2.json 50h, _state/sec-bulk.json 50h, 13f-clone-alpha.json 51h, playbook-rules-public.json 52h, playbook-rules.json 52h, audit/fabrication-weekly.json 53h, warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json 53h, warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json 53h, warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json 53h, warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json 53h, history/signal-halflife-history.json 53h, signal-halflife.json 53h, _state/ishares-product-map.json 55h, history/rebalance-eventstudy.json 61h, meta-improver-state.json 61h, trade-map.json 63h, capital-inflows-countries.json 64h
- `11:19:17` DEAD >=7d (152); crossed the line since the Nov 30 run (7): config/cryptoquant-spec.json 182h<-justhodl-cryptoquant, cryptoquant-onchain.json 182h<-justhodl-cryptoquant, history/alt-px-cm.json 182h<-justhodl-cryptoquant, cryptoquant-series.json 182h<-justhodl-cryptoquant, history/cryptoquant.json 182h<-justhodl-cryptoquant, sec-cik-ticker-map.json 191h<-justhodl-sec-8k-enrich, warm/imf-full/manifest.json 216h<-justhodl-imf-full
- `11:19:17` ⚠ 7 declared output(s) crossed the 7-day line since the Nov 30 run (imf-full / buyback-scanner / index-inclusion / whales sat at 166-168 h then; a Monday slot that fired made them fresh): config/cryptoquant-spec.json<-justhodl-cryptoquant, cryptoquant-onchain.json<-justhodl-cryptoquant, history/alt-px-cm.json<-justhodl-cryptoquant, cryptoquant-series.json<-justhodl-cryptoquant, history/cryptoquant.json<-justhodl-cryptoquant, sec-cik-ticker-map.json<-justhodl-sec-8k-enrich, warm/imf-full/manifest.json<-justhodl-imf-full
- `11:19:17` MISSING objects (24): _state/signal-alpha-map.json<-justhodl-signal-scorecard, _telegram-chat.json<-justhodl-alpha-compass, _tmp/trend-reversal-partial.json<-justhodl-trend-reversal, activist-radar.json<-justhodl-activist-radar, biotech-catalysts.json<-justhodl-biotech-catalysts, earnings-transcripts.json<-justhodl-earnings-transcripts, engine-robustness.json<-justhodl-engine-robustness, ipo-calendar.json<-justhodl-ipo-calendar, kill-switch-state.json<-justhodl-kill-switch, prediction-markets.json<-justhodl-prediction-markets, regsho-threshold.json<-justhodl-regsho, retail-attention.json<-justhodl-retail-attention, sentiment-surveys.json<-justhodl-sentiment-surveys, signal-genealogy-research/cache/current.json<-justhodl-signal-genealogy, symbology/bond-cusips.json<-justhodl-symbology-master, symdir/wb-indicators.json.gz<-justhodl-symdir, transcripts-index.json<-justhodl-transcript-indexer, tv-descriptions.json<-justhodl-tv-notes-ingest, usaspending-contracts.json<-justhodl-usaspending, uspto-patents.json<-justhodl-uspto-patents, warm/asia-trade/kr/403Y001__exports-imports.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y009__industrial-production.json.gz<-justhodl-asia-trade-full, warm/asia-trade/kr/901Y011__manufacturing-shipments.json.gz<-justhodl-asia-trade-full, warm/blackswan/vn_VNINDEX.json<-justhodl-blackswan-watch,justhodl-bottom
- `11:19:17` watched outputs (desks, banks, monitors):
- `11:19:17`   data/strength.json: 7.6 h old (4469031 B) -> FRESH
- `11:19:17`   data/strength-wide.json: 7.6 h old (2129706 B) -> FRESH
- `11:19:17`   data/leaders.json: 7.5 h old (3112645 B) -> FRESH
- `11:19:17`   data/bottom.json: 7.5 h old (2323078 B) -> FRESH
- `11:19:17`   data/stock-volatility.json: 7.2 h old (2784490 B) -> FRESH
- `11:19:18`   data/campaign-scan.json: 7.2 h old (2345908 B) -> FRESH
- `11:19:18`   data/etf-true-flows.json: 19.4 h old (1118865 B) -> FRESH
- `11:19:18`   data/ici-flows.json: 254.2 h old (32177 B) -> DEAD
- `11:19:18`   data/13f-book.json: 18.7 h old (2438689 B) -> FRESH
- `11:19:18`   data/warm/polygon-full/eod/manifest.json: 8.1 h old (1580 B) -> FRESH
- `11:19:18`   data/warm/factor-book/manifest.json: 8.3 h old (20485 B) -> FRESH
- `11:19:18`   data/warm/history-book/manifest.json: 8.0 h old (11578 B) -> FRESH
- `11:19:18`   data/corporate-actions/_state.json: 4.6 h old (66 B) -> FRESH
- `11:19:18`   data/_freshness-monitor.json: 3.3 h old (1111139 B) -> FRESH
- `11:19:18`   _health/fleet.json: 8.8 h old (10555 B) -> FRESH
- `11:19:19`   _health/cadence-manifest.json: 10.7 h old (114940 B) -> FRESH
- `11:19:19`   data/ciss-stress.json: 4.1 h old (4620622 B) -> FRESH
- `11:19:19`   data/ciss-sovereign.json: 4.1 h old (820872 B) -> FRESH
- `11:19:19`   data/ciss-sovereign-world.json: 4.0 h old (756615 B) -> FRESH
- `11:19:19`   data/ciss-dollar-shortage.json: 4.0 h old (1021311 B) -> FRESH
- `11:19:19`   data/ciss-sovereign-history.json: 4.1 h old (2335347 B) -> FRESH
- `11:19:19`   data/10kq-filings.json: 390.2 h old (6573546 B) -> DEAD
- `11:19:19`   data/insider-trades.json: 14.1 h old (2095676 B) -> FRESH
- `11:19:19`   data/regime-map.json: 14.3 h old (227532 B) -> FRESH
- `11:19:19`   data/regime-map-prev.json: 14.3 h old (27197 B) -> FRESH
- `11:19:19`   data/credit-before-equity.json: 12.7 h old (3220450 B) -> FRESH
- `11:19:19`   credit/credit-before-equity-history.json: 12.7 h old (128983 B) -> FRESH
- `11:19:20`   data/global-flow-map.json: 11.6 h old (186262 B) -> FRESH
- `11:19:20`   data/etf-flows.json: 23.7 h old (94306 B) -> FRESH
- `11:19:20`   data/feed-catalog.json: 340.3 h old (20011493 B) -> DEAD
- `11:19:20`   data/sec-fund-holdings.json: 12.5 h old (54190 B) -> FRESH
- `11:19:20`   data/sec-money-funds.json: 12.5 h old (65310 B) -> FRESH
- `11:19:20`   data/warm/sec-datasets/manifest.json: 12.5 h old (140818 B) -> FRESH
- `11:19:20`   data/credit-before-equity-funds.json: 12.7 h old (6379568 B) -> FRESH
- `11:19:20`   data/corp-bonds.json: 15.0 h old (9158532 B) -> FRESH
- `11:19:20`   data/breadth-thrust.json: 13.5 h old (9690 B) -> FRESH
- `11:19:20`   data/cds-desk.json: 7.3 h old (1427913 B) -> FRESH
- `11:19:20`   data/providers/mof/weekly-securities.json: 121.3 h old (187498 B) -> STALE
- `11:19:20`   data/canary-warroom.json: 14.5 h old (187900 B) -> FRESH
- `11:19:21`   data/warroom-history.json: 14.5 h old (80242 B) -> FRESH
- `11:19:21`   data/canary-grid.json: 19.7 h old (30034 B) -> FRESH
- `11:19:21`   data/crisis-canaries.json: 21.8 h old (12846 B) -> FRESH
- `11:19:21`   data/country-risk-premiums.json: 90.2 h old (15825 B) -> STALE
- `11:19:21`   data/equity-risk-premium.json: 36.0 h old (78928 B) -> STALE
- `11:19:21`   data/industry-benchmarks.json: 90.2 h old (213012 B) -> STALE
- `11:19:21`   data/warm/damodaran/manifest.json: 12.0 h old (116233 B) -> FRESH
- `11:19:21`   data/eva-spread.json: 10.6 h old (147532 B) -> FRESH
- `11:19:21`   data/gf-value.json: 13.3 h old (492950 B) -> FRESH
- `11:19:21`   data/cot-desk.json: 13.1 h old (1678432 B) -> FRESH
- `11:19:22`   data/cot-feed.json: 13.2 h old (33006 B) -> FRESH
- `11:19:22`   data/crypto-cot.json: 13.3 h old (1470 B) -> FRESH
- `11:19:22`   data/cftc-deep-view.json: 13.1 h old (12078 B) -> FRESH
- `11:19:22`   data/cot-extremes.json: 13.1 h old (201 B) -> FRESH
- `11:19:22`   data/cftc-all-cache.json: 13.4 h old (89542 B) -> FRESH
- `11:19:22`   data/warm/cftc/history/manifest.json: 13.6 h old (65208 B) -> FRESH
- `11:19:22`   data/cot-desk/state.json: 13.1 h old (12301 B) -> FRESH
- `11:19:22`   data/global-markets.json: 11.5 h old (25960 B) -> FRESH
- `11:19:22`   data/global-markets-desk.json: 11.5 h old (535998 B) -> FRESH
- `11:19:22`   data/global-sovereign.json: 17.0 h old (35135 B) -> FRESH
- `11:19:22`   data/global-sovereign-history.json: 17.0 h old (13092 B) -> FRESH
- `11:19:22`   data/global-markets/state.json: 11.5 h old (3829 B) -> FRESH
- `11:19:23`   data/compound-history.json: 38.1 h old (80092 B) -> STALE
- `11:19:23`   data/compound-signals.json: 14.1 h old (1851426 B) -> FRESH
- `11:19:23`   data/options-flow-scanner.json: 13.2 h old (17864637 B) -> FRESH
- `11:19:23`   data/dollar-desk.json: 11.4 h old (482419 B) -> FRESH
- `11:19:23`   data/dollar-desk/state.json: 11.4 h old (9563 B) -> FRESH
- `11:19:23`   data/dollar-radar.json: 16.0 h old (1043795 B) -> FRESH
- `11:19:23`   data/warm/bis/xru/latest-summary.json: 13.7 h old (460 B) -> FRESH
- `11:19:23`   data/capital-inflows-countries.json: 63.6 h old (338450 B) -> STALE
- `11:19:23`   data/trade-map.json: 62.7 h old (256046 B) -> STALE
- `11:19:23`   data/world-data/index.json: 6.6 h old (5169 B) -> FRESH
- `11:19:23`   data/world-data/list.json: 6.6 h old (443343 B) -> FRESH
- `11:19:23`   data/warm/us-eod/manifest.json: 8.6 h old (1252 B) -> FRESH
- `11:19:23`   data/institutions.json: 18.6 h old (517978 B) -> FRESH
- `11:19:24`   data/institutions/managers.json: 18.6 h old (1527814 B) -> FRESH
- `11:19:24`   data/warm/institutions/_state/state.json.gz: 18.6 h old (274690 B) -> FRESH
- `11:19:24`   data/warm/etf-bank/manifest.json: 23.5 h old (2978 B) -> FRESH
- `11:19:24`   data/etf-universe.json: 23.1 h old (432153 B) -> FRESH
- `11:19:24`   data/etf-universe/funds.json: 23.1 h old (1444179 B) -> FRESH
- `11:19:24`   data/warm/13f-harvest/manifest.json: 1.9 h old (1526 B) -> FRESH
- `11:19:24`   data/ici-flows.json: 254.2 h old (32177 B) -> DEAD
- `11:19:24` ⚠   data/equity-research.json: missing
- `11:19:24`   data/warm/imf-full/manifest.json: 215.9 h old (462 B) -> DEAD
- `11:19:24`   data/buyback-scanner.json: 47.3 h old (76039 B) -> STALE
- `11:19:24`   data/index-inclusion.json: 46.3 h old (5563 B) -> STALE
- `11:19:24`   data/whales.json: 46.1 h old (735462 B) -> STALE
- `11:19:25`   portfolio/risk.json: 11.6 h old (44309 B) -> FRESH
- `11:19:25`   portfolio/snapshot.json: 1116.6 h old (641201 B) -> DEAD
## E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through 30; the Nov 30 11:26 daytime refresh re-run spent 480 requests and met three 429s

- `11:19:25` data/warm/fmp/manifest.json (11.7 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
- `11:19:25` data/warm/fmp-bank/manifest.json (11.9 h old): held False until None | {"version": "1.3.0", "key_status": "ok"}
## F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)

- `11:19:25` data/_fleet-monitor.json (8.8 h old): version 1.3.0 | scanned None | detected None | raised 2 | dlq {} | sns_sent True telegram_sent False
- `11:19:25`   alert: {"lambda": "justhodl-equity-research", "severity": "CRITICAL", "error_category": "THROTTLED", "diagnostic_text_private": true, "invocations": 2, "errors": 0, "throttles": 1, "error_rate_pct": 0.0}
- `11:19:25`   alert: {"lambda": "<DLQ>", "severity": "WARNING", "error_category": "DLQ_BACKLOG", "diagnostic_text_private": true, "dlq_depth": {"available": true, "visible": 3104, "inflight": 0, "total": 3104}}
## G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)

- `11:19:25` data/ciss-research/sovereign: 14 object(s) | newest world-state.json 4.0 h | oldest b5f96afde2fe6bf541a1fae8277fb38abf4977bb623de3fab0 235.7 h
- `11:19:25` data/repo-market: 2 object(s) | newest repo-market-history.json 13.4 h | oldest repo-market-history.json 13.4 h
- `11:19:25` data/dealer: 60 object(s)+ | newest dealer-gex.json 14.7 h | oldest migration.json 1775.0 h
- `11:19:26` data/warm/ofr: 60 object(s)+ | newest _last-check.json 8.8 h | oldest FICC-SPONSORED_REPO_VOL.json.gz 2587.0 h
- `11:19:26` data/ofr: 3 object(s) | newest ofr-fsi.json 8.8 h | oldest ofr-stfm.json 2855.8 h
## H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')

- `11:19:26` control 54.6 d old: contract capital-structure-recurring-refresh.v1 | status failed | started 2026-10-08T20:28:05.951329+00:00 | failed_at 2026-10-08T22:00:40.571580+00:00 | error_type ValueError | active_phase part-2 | completed ['plan', 'part-1'] | review {}
- `11:19:26` ⚠ capital-structure control still 'failed' (since 2026-10-08T22:00:40.571580+00:00) - every scheduled plan stops at 04:46 UTC until release_failed_control runs with an ops number and a review note (Khalid's call; this run does not release it)
- `11:19:26` ✅ read-only; nothing changed, nothing released, nothing re-invoked

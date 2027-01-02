# ops 7200 - documents not rewritten although their engine runs (read-only)

**Status:** success  
**Duration:** 21.8s  
**Finished:** 2026-12-03T13:27:12+00:00  

## Data

| history_state_cache_settings_file | main_document | main_documents | main_engines | main_engines_failing | one_time_migration_receipt |
|---|---|---|---|---|---|
| 70 | 43 |  |  |  | 17 |
|  |  | 43 | 33 | 9 |  |

## Log
## A. engines that do not run every day (live): engine=longest pause in hours

- `13:27:07` 154 engine(s) pause longer than a day; 12 have every schedule switched off; 650 run at least daily
- `13:27:07`   LIVE justhodl-13f-clone-alpha=168 justhodl-13f-price-divergence=72 justhodl-accumulation-radar=72 justhodl-alpha-calibrator=168 justhodl-analyst-consensus=72 justhodl-asset-discovery=744 justhodl-auction-desk=72 justhodl-auction-grader=72 justhodl-auction-tail=72
- `13:27:07`   LIVE justhodl-bagger-engine=168 justhodl-bank-stress=72 justhodl-base-rates=168 justhodl-beaters-grader=168 justhodl-bis-crossborder=168 justhodl-bond-desk=72 justhodl-bond-trace=72 justhodl-bond-warroom=72 justhodl-bottom=72
- `13:27:07`   LIVE justhodl-brain-compiler=744 justhodl-brain-sync=744 justhodl-buyback-scanner=168 justhodl-calibration-snapshotter=168 justhodl-capex-pulse=72 justhodl-cds-desk=72 justhodl-cds-proxy=72 justhodl-chart-vision=72 justhodl-china-liquidity=72
- `13:27:07`   LIVE justhodl-coffee-can=72 justhodl-commodity-curves=72 justhodl-compound-aggregator=72 justhodl-consensus-bottom=72 justhodl-convexity-scorer=72 justhodl-corp-bonds=72 justhodl-credit-stress=72 justhodl-crisis-knowledge-base=72 justhodl-cross-asset-regime=72
- `13:27:07`   LIVE justhodl-cross-asset-rv=72 justhodl-crypto-etf-arb=72 justhodl-dark-pool=72 justhodl-dealer-gex=72 justhodl-desk-returns=72 justhodl-dex-scanner=72 justhodl-digest-trends-ai=72 justhodl-dix=72 justhodl-earnings-confluence=72
- `13:27:07`   LIVE justhodl-earnings-nlp=72 justhodl-ecb-history=72 justhodl-edge-discovery=168 justhodl-equity-ftd=96 justhodl-esi=72 justhodl-etf-census=408 justhodl-event-study=72 justhodl-fabrication-weekly=168 justhodl-factor-decomposition=168
- `13:27:07`   LIVE justhodl-factor-returns=72 justhodl-failure-library=72 justhodl-fi-census=408 justhodl-fifx-vol-migration=72 justhodl-finra-short=72 justhodl-floor-audit=72 justhodl-forced-selling-bounce=72 justhodl-fortress=42 justhodl-forward-returns=168
- `13:27:07`   LIVE justhodl-fragile-states-index=168 justhodl-fundamental-census=408 justhodl-fundamentals-engine=72 justhodl-global-flow-desk=72 justhodl-global-liquidity=72 justhodl-global-macro=72 justhodl-gsi-calibrator=168 justhodl-gsi-horizons=168 justhodl-hiring-velocity=168
- `13:27:07`   LIVE justhodl-historical-analogs=72 justhodl-imf-full=168 justhodl-implied-prob=72 justhodl-index-inclusion=168 justhodl-insider-aggregate=72 justhodl-institutional-footprint=72 justhodl-inventory-drawdown=168 justhodl-jsi-calibrator=168 justhodl-leading-markets=72
- `13:27:07`   LIVE justhodl-liquidity-profile=168 justhodl-live-pulse=72 justhodl-ma-target-predictor=168 justhodl-ma200-reclaim=72 justhodl-margin-lending=72 justhodl-market-internals=72 justhodl-master-ranker=72 justhodl-mean-reversion=72 justhodl-meta-improver=168
- `13:27:07`   LIVE justhodl-methodology-scout=168 justhodl-miss-calibrator=168 justhodl-naaim=144 justhodl-nyfed-dealer-survey=168 justhodl-nyfed-pd=144 justhodl-options-analytics=72 justhodl-options-gamma=72 justhodl-page-ai-commentary=72 justhodl-playbook-engine=168
- `13:27:07`   LIVE justhodl-pm-decision=72 justhodl-pnl-tracker=72 justhodl-political-trades=72 justhodl-polygon-options-flow=72 justhodl-powell-pivot=72 justhodl-prediction-snapshotter=72 justhodl-premortem-engine=72 justhodl-price-redundancy=72 justhodl-provider-window-sentinel=168
- `13:27:07`   LIVE justhodl-readthrough=72 justhodl-repo-lending=72 justhodl-resilience=72 justhodl-scarcity-radar=72 justhodl-seasonality=168 justhodl-sec-bulk=168 justhodl-sector-capital-fusion=72 justhodl-sector-flow-state=72 justhodl-self-improvement=72
- `13:27:07`   LIVE justhodl-sellside-views=72 justhodl-shadow-lab=72 justhodl-short-pressure=72 justhodl-signal-halflife=168 justhodl-signal-orthogonality=168 justhodl-smart-money-13f=168 justhodl-sp500=72 justhodl-spx-beaters=168 justhodl-spx-history=168
- `13:27:07`   LIVE justhodl-spx-ma=72 justhodl-squeeze-fuel=72 justhodl-stock-xray=72 justhodl-strategist=72 justhodl-strategy-portfolio=168 justhodl-streaming-fanout=72 justhodl-student-rsi=72 justhodl-symbol-dictionary=168 justhodl-term-premium=72
- `13:27:07`   LIVE justhodl-thesis-engine=72 justhodl-tiingo-news=72 justhodl-trade-ticket-monitor=72 justhodl-trade-tickets=72 justhodl-transcript-query=168 justhodl-treasury-noise=72 justhodl-treasury-rehypo=72 justhodl-trend-reversal=72 justhodl-usd-funding=72
- `13:27:07`   LIVE justhodl-vix-curve=72 justhodl-warroom-weights=744 justhodl-weekly-ai-review=168 justhodl-whales=168 justhodl-wl-engines=72 justhodl-world-uncertainty-index=96 justhodl-worldbank-wgi=168 justhodl-xbrl-fundamentals=168 manufacturing-global-agent=72
- `13:27:07`   LIVE treasury-api=96
- `13:27:07`   OFF ecb-auto-updater justhodl-bloomberg-v8 justhodl-crypto-intel justhodl-engine-robustness justhodl-hist-banker justhodl-ici-flows justhodl-khalid-metrics justhodl-kill-switch justhodl-microcap-float-squeeze justhodl-sec-8k justhodl-sector-tilt justhodl-transcript-indexer
## B. not rewritten although the engine has a live schedule: by kind

- `13:27:07` MAIN document: 43 | age median 266 h, youngest 39 h, oldest 5269 h
- `13:27:07` history / state / cache / settings file: 70 | age median 1785 h, youngest 42 h, oldest 5321 h
- `13:27:07` one-time migration receipt: 17 | age median 1792 h, youngest 1749 h, oldest 1810 h
- `13:27:07`     data/fails-research/migration.json (75 d) <- settlement-fails | data/alpha-research/migration-compass.json (75 d) <- alpha-compass | data/alpha-research/migration-brief.json (75 d) <- alpha-daily-brief | data/reversal-research/migration.json (75 d) <- liquidity-reversal
- `13:27:07`     data/dealer-research/migration.json (75 d) <- nyfed-pd | data/funding-research/migration.json (75 d) <- eurodollar-plumbing | data/yen-research/migration.json (75 d) <- yen-carry | data/carry-research/migration.json (75 d) <- carry-surface
- `13:27:07`     data/tic-research/migration.json (75 d) <- capital-inflows | data/foreign-research/migration.json (75 d) <- foreign-flows | data/tic-view/migration.json (75 d) <- tic-flows | data/official-research/migration.json (75 d) <- official-pulse
- `13:27:07`     data/etf-research/migration.json (75 d) <- etf-true-flows | data/flow-desk-research/migration.json (74 d) <- global-flow-desk | data/provider-flow-research/migration.json (73 d) <- capital-flow-radar | data/etf-holdings-research/migration.json (73 d) <- etf-constituents
- `13:27:07`     data/etf-desk-research/migration.json (73 d) <- etf-global-desk
- `13:27:07`     learning/prompt_templates.json (222 d) <- morning-intelligence | data/quiver-congress-cache.json (161 d) <- political-stocks | data/ka-config.json (142 d) <- ka-metrics | learning/improvement_log.json (130 d) <- morning-intelligence
- `13:27:07`     data/audit/inventory.json (120 d) <- audit-loop | data/macro-frontrun-sniffer-history.json (119 d) <- ai-brief-router | data/frontrun-sniffer-history.json (119 d) <- ai-brief-router | data/auction-crisis-alert-state.json (119 d) <- auction-crisis-ai
- `13:27:07`     data/divergence-interpreted-state.json (119 d) <- divergence-interpreter | data/a2a/inbox/claude-audit.json (118 d) <- backend-agent | data/a2a/inbox/claude.json (118 d) <- backend-agent | data/warm/portwatch/layer-choice.json (113 d) <- port-cargo
- `13:27:07`     data/warm/tv-bars/_index.json (110 d) <- tv-bars | data/warm/tv-bars/_state.json (110 d) <- tv-bars | data/tv-bars-status.json (110 d) <- tv-bars | data/warm/nyfed-research/_manifest.json (109 d) <- src-mirror
- `13:27:07`     data/floor-audit/config.json (105 d) <- floor-audit | data/fomc-calibration.json (79 d) <- fomc-reaction | foreign-flows/releases.json (77 d) <- foreign-flows | data/history/lev-etf-tilt.json (77 d) <- margin-lending
- `13:27:07`     data/config/nyfed-pd-spec.json (77 d) <- nyfed-pd | data/composite-snapshots.json (76 d) <- liquidity-inflection | data/fred-cache.json (76 d) <- daily-report-v3 | data/credit-stress-history.json (75 d) <- credit-stress
- `13:27:07`     data/insider-aggregate-history.json (75 d) <- insider-aggregate | data/history/global-flow-desk.json (75 d) <- global-flow-desk | data/khalid-adaptive-history.json (75 d) <- khalid-adaptive | data/alpha-compass-history.json (75 d) <- alpha-compass
- `13:27:07`     data/history/nyfed-pd-corp.json (75 d) <- nyfed-pd | data/history/nyfed-pd.json (75 d) <- nyfed-pd | data/etf-shares-snapshots/latest.json (75 d) <- etf-true-flows | data/etf-shares-history.json (75 d) <- etf-true-flows
- `13:27:07`     data/capital-flow-history.json (75 d) <- capital-flow | data/risk-regime-state.json (74 d) <- risk-regime | data/vrp-history.json (74 d) <- vrp | data/market-extremes-history.json (74 d) <- market-extremes
- `13:27:07`     data/13f-state/first-seen.json (74 d) <- 13f-positions | data/13f-cusip-map.json (74 d) <- 13f-positions | data/13f-price-anchors.json (74 d) <- 13f-positions | data/jsi-overlay-history.json (74 d) <- stress-index
- `13:27:07`     data/gsi-dim-history.json (74 d) <- global-stress | data/vol-surface-history.json (74 d) <- vol-surface | data/capitulation-history.json (74 d) <- capitulation | data/retail-attention-history.json (74 d) <- retail-sentiment
- `13:27:07`     data/retail-alert-state.json (74 d) <- retail-sentiment | data/tail-risk-history.json (73 d) <- tail-risk | data/etf-flow-hist/_index.json (73 d) <- etf-global-desk | data/impact/etf-holdings-index.json (73 d) <- flow-lookthrough
- `13:27:07`     data/cycle-clock-history.json (73 d) <- cycle-clock | estimate-revisions/state.json (67 d) <- estimate-revisions | data/trade-monitor-snapshots.json (66 d) <- trade-ticket-monitor | data/history-index.json (52 d) <- history-snapshotter
- `13:27:07`     data/miss-calibrator-proposals.json (48 d) <- miss-calibrator | data/positioning-analog.json (38 d) <- positioning-analog | data/signal-genealogy-research/current.json (36 d) <- signal-genealogy | data/factor-data-cache.json (25 d) <- factor-decomposition
- `13:27:07`     data/china-liquidity-history.json (21 d) <- china-liquidity | pboc/afre-flow-cache.json (21 d) <- china-liquidity | data/history/bond-crisis-analogs.json (17 d) <- bond-desk | data/feed-catalog.json (15 d) <- feed-catalog
- `13:27:07`     data/warm/imf-full/_state/state.json (10 d) <- imf-full | data/warm/imf-full/manifest.json (10 d) <- imf-full | data/config/cryptoquant-spec.json (8 d) <- cryptoquant | data/history/alt-px-cm.json (8 d) <- cryptoquant
- `13:27:07`     data/history/cryptoquant.json (8 d) <- cryptoquant | data/history/rebalance-eventstudy.json (3 d) <- rebalance-radar | data/money-flow-state.json (2 d) <- money-flow-state | data/backlog-coverage-cache.json (2 d) <- backlog
- `13:27:07`     data/warm/usgov/bea/catalog.json (2 d) <- usgov-direct | data/warm/usgov/bea/parameter-map.json (2 d) <- usgov-direct
## C. MAIN documents not rewritten: how the engine's runs ended

- `13:27:12`   data/dealer-survey.json (220 d old) <- justhodl-nyfed-dealer-survey [pause 168 h] runs 3d 1 failed 0 | last run 45 h ago, 1 s | labels {} | words {}
- `13:27:12`   sec-filings-cache/company-tickers.json (195 d old) <- justhodl-sec-filing-diff [pause 24 h] runs 3d 3 failed 0 | last run 1 h ago, 16 s | labels {} | words {}
- `13:27:12`   data/frontrun-sniffer.json (85 d old) <- justhodl-ai-brief-router [pause 11 h] runs 3d 18 failed 0 | last run 1 h ago, 3 s | labels {} | words {}
- `13:27:12`   data/macro-frontrun-sniffer.json (85 d old) <- justhodl-ai-brief-router [pause 11 h] runs 3d 18 failed 0 | last run 1 h ago, 3 s | labels {} | words {}
- `13:27:12`   data/crypto-funding.json (85 d old) <- justhodl-crypto-funding [pause 24 h] runs 3d 6 failed 0 | last run 8 h ago, 1 s | labels {} | words {}
- `13:27:12`   data/providers/h41/WLRRAFOIAL.json (76 d old) <- justhodl-official-pulse [pause 24 h] runs 3d 3 failed 0 | last run 23 h ago, 38 s | labels {} | words {}
- `13:27:12`   data/ath.json (76 d old) <- justhodl-daily-report-v3 [pause 24 h] runs 3d 6 failed 0 | last run 21 h ago, 87 s | labels {'HTTP 404': 1} | words {'not found': 1}
- `13:27:12`   data/audit/treasury-fiscal-backfill-v2.json (75 d old) <- justhodl-backfill-orchestrator [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 2 s | labels {} | words {}
- `13:27:12`   data/retail-alerts.json (74 d old) <- justhodl-retail-sentiment [pause 24 h] runs 3d 3 failed 0 | last run 18 h ago, 27 s | labels {} | words {}
- `13:27:12`   data/share-flows.json (68 d old) <- justhodl-share-flows [pause 24 h] runs 3d 9 failed 9 | last run 24 h ago, 0 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   data/catalyst-clusters.json (67 d old) <- justhodl-catalyst-clusters [pause 24 h] runs 3d 3 failed 0 | last run 23 h ago, 1 s | labels {} | words {}
- `13:27:12`   data/trade-tickets-ai-rationale.json (66 d old) <- justhodl-ticket-ai-rationale [pause 24 h] runs 3d 3 failed 0 | last run 22 h ago, 0 s | labels {} | words {}
- `13:27:12`   data/position-sizing.json (64 d old) <- justhodl-position-sizer [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 0 s | labels {} | words {}
- `13:27:12`   config/engine-contracts.json (56 d old) <- justhodl-contract-gate [pause 24 h] runs 3d 3 failed 0 | last run 0 h ago, 101 s | labels {} | words {'stale': 1}
- `13:27:12`   data/estimate-revisions.json (54 d old) <- justhodl-estimate-revisions [pause 24 h] runs 3d 18 failed 18 | last run 1 h ago, 1 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   analytics/backtest_results.json (52 d old) <- justhodl-research-backtest [pause 24 h] runs 3d 9 failed 9 | last run 2 h ago, 855 s | labels {'RuntimeError': 1, 'Traceback': 1} | words {}
- `13:27:12`   data/treasury-auctions.json (48 d old) <- justhodl-sovereign-fiscal [pause 24 h] runs 3d 3 failed 0 | last run 6 h ago, 20 s | labels {} | words {}
- `13:27:12`   data/dark-pool.json (47 d old) <- justhodl-dark-pool [pause 72 h] runs 3d 18 failed 18 | last run 14 h ago, 0 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   data/causality-discoveries.json (43 d old) <- justhodl-causality-scanner [pause 24 h] runs 3d 9 failed 9 | last run 23 h ago, 600 s | labels {} | words {}
- `13:27:12`   data/china-liquidity.json (21 d old) <- justhodl-china-liquidity [pause 72 h] runs 3d 6 failed 0 | last run 23 h ago, 84 s | labels {'EvidenceError': 2} | words {'refus': 1}
- `13:27:12`   data/10kq-filings.json (17 d old) <- justhodl-sec-10kq [pause 24 h] runs 3d 3 failed 0 | last run 8 h ago, 4 s | labels {'ValueError': 1} | words {'refus': 1}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXB.json (11 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/DTWEXM.json (11 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/cryptoquant-onchain.json (8 d old) <- justhodl-cryptoquant [pause 24 h] runs 3d 9 failed 9 | last run 16 h ago, 181 s | labels {'HTTP 403': 6, 'AssertionError': 3, 'Traceback': 3} | words {'forbidden': 3}
- `13:27:12`   data/cryptoquant-series.json (8 d old) <- justhodl-cryptoquant [pause 24 h] runs 3d 9 failed 9 | last run 16 h ago, 181 s | labels {'HTTP 403': 6, 'AssertionError': 3, 'Traceback': 3} | words {'forbidden': 3}
- `13:27:12`   sec/company-tickers.json (8 d old) <- justhodl-deal-scanner [pause 24 h] runs 3d 3 failed 0 | last run 15 h ago, 12 s | labels {} | words {'stale': 1}
- `13:27:12`   data/providers/mof/weekly-securities.json (6 d old) <- justhodl-global-flows [pause 24 h] runs 3d 3 failed 0 | last run 3 h ago, 5 s | labels {} | words {}
- `13:27:12`   data/symdir/fred-titles.json (6 d old) <- justhodl-symdir [pause 18 h] runs 3d 2812 failed 0 | last run 0 h ago, 0 s | labels {} | words {}
- `13:27:12`   data/fortress-backtest.json (4 d old) <- justhodl-fortress [pause 42 h] runs 3d 3 failed 0 | last run 10 h ago, 107 s | labels {} | words {}
- `13:27:12`   data/katlin-backtest.json (4 d old) <- justhodl-katlin [pause 24 h] runs 3d 7 failed 0 | last run 8 h ago, 184 s | labels {'HTTP 429': 1} | words {'DATA_HOLD': 1, 'HOLD': 1, 'stale': 1}
- `13:27:12`   data/families.json (4 d old) <- justhodl-families-feed [pause 24 h] runs 3d 7 failed 6 | last run 2 h ago, 47 s | labels {} | words {}
- `13:27:12`   data/port-cargo.json (4 d old) <- justhodl-port-cargo [pause 24 h] runs 3d 7 failed 6 | last run 1 h ago, 135 s | labels {} | words {}
- `13:27:12`   data/signal-fabric.json (3 d old) <- justhodl-signal-fabric [pause 24 h] runs 3d 7 failed 6 | last run 13 h ago, 17 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   data/feature-bus.json (3 d old) <- justhodl-signal-fabric [pause 24 h] runs 3d 7 failed 6 | last run 13 h ago, 17 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   data/best-setups.json (3 d old) <- justhodl-best-setups [pause 24 h] runs 3d 3 failed 0 | last run 14 h ago, 26 s | labels {} | words {}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/RTWEXBGS.json (3 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/TWEXAFEGSMTH.json (3 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/TWEXBGSMTH.json (3 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/warm/fred-scoped/Dollar_TradeWeighted/TWEXEMEGSMTH.json (3 d old) <- justhodl-repo [pause 24 h] runs 3d 3 failed 0 | last run 7 h ago, 341 s | labels {} | words {'skipp': 2, 'unchanged': 1}
- `13:27:12`   data/fundgraph/symdir2.json (3 d old) <- justhodl-fundamental-graphs [pause 24 h] runs 3d 117 failed 0 | last run 4 h ago, 71 s | labels {} | words {'stale': 4}
- `13:27:12`   data/fabric-events.json (2 d old) <- justhodl-signal-fabric [pause 24 h] runs 3d 7 failed 6 | last run 13 h ago, 17 s | labels {'ValueError': 3, 'Traceback': 3} | words {}
- `13:27:12`   data/opportunities.json (2 d old) <- justhodl-opportunity-engine [pause 24 h] runs 3d 3 failed 0 | last run 23 h ago, 56 s | labels {} | words {'stale': 18}
- `13:27:12`   data/report.json (2 d old) <- justhodl-daily-report-v3 [pause 24 h] runs 3d 6 failed 0 | last run 21 h ago, 87 s | labels {'HTTP 404': 1} | words {'not found': 1}
- `13:27:12` engines of MAIN documents with failed runs in 3 days: justhodl-causality-scanner, justhodl-cryptoquant, justhodl-dark-pool, justhodl-estimate-revisions, justhodl-families-feed, justhodl-port-cargo, justhodl-research-backtest, justhodl-share-flows, justhodl-signal-fabric
## D. absent declared outputs (engine has a live schedule) and documents of switched-off schedules

- `13:27:12`   ABSENT ai/catalog.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/control.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/cost/mtd-sagemaker.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/datasets/brain/latest.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/market-read/anthropic-health.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/policy.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/pricing.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT ai/read-model/latest.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT data/signal-genealogy-research/cache/current.json <- justhodl-signal-genealogy [pause 24 h]
- `13:27:12`   ABSENT data/symbology/bond-cusips.json <- justhodl-symbology-master [pause 24 h]
- `13:27:12`   ABSENT data/warm/blackswan/vn_VNINDEX.json <- justhodl-blackswan-watch [pause 24 h]
- `13:27:12`   ABSENT factory/gearb/champion.json <- justhodl-ai [pause 23 h]
- `13:27:12`   ABSENT kcs/flash-cache.json <- justhodl-asia-leads [pause 24 h]
- `13:27:12`   ABSENT latest_brief.json <- macro-financial-intelligence [pause 24 h]
- `13:27:12`   ABSENT provider-window-sentinel/events.json <- justhodl-provider-window-sentinel [pause 168 h]
- `13:27:12`   ABSENT spend-governor/state.json <- justhodl-spend-governor [pause 1 h]
- `13:27:12`   ABSENT spx-beaters/ai-cache.json <- justhodl-spx-beaters [pause 168 h]
- `13:27:12`   ABSENT treasury_historical_comprehensive.json <- treasury-api [pause 96 h]
- `13:27:12`   SCHEDULE OFF crypto-intel.json (7 h old) <- justhodl-crypto-intel
- `13:27:12`   SCHEDULE OFF data/8k-filings.json (1137 h old) <- justhodl-sec-8k
- `13:27:12`   SCHEDULE OFF data/bloomberg-report.json (15 h old) <- justhodl-bloomberg-v8
- `13:27:12`   SCHEDULE OFF data/crypto-intel-history.json (7 h old) <- justhodl-crypto-intel
- `13:27:12`   SCHEDULE OFF data/engine-robustness.json (absent) <- justhodl-engine-robustness
- `13:27:12`   SCHEDULE OFF data/ici-flows.json (275 h old) <- justhodl-ici-flows
- `13:27:12`   SCHEDULE OFF data/ici-fund-flows.json (106 h old) <- justhodl-ici-flows
- `13:27:12`   SCHEDULE OFF data/khalid-analysis.json (21 h old) <- justhodl-khalid-metrics
- `13:27:12`   SCHEDULE OFF data/khalid-config.json (3404 h old) <- justhodl-khalid-metrics
- `13:27:12`   SCHEDULE OFF data/kill-switch-state.json (absent) <- justhodl-kill-switch
- `13:27:12`   SCHEDULE OFF data/microcap-float-squeeze.json (10 h old) <- justhodl-microcap-float-squeeze
- `13:27:12`   SCHEDULE OFF data/transcripts-index.json (absent) <- justhodl-transcript-indexer
- `13:27:12`   SCHEDULE OFF ecb_data.json (absent) <- ecb-auto-updater
- `13:27:12` ✅ read complete

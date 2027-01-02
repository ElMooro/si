# ops 7199 - the freshness notice: real trouble or the monitor's one-size limit (read-only)

**Status:** success  
**Duration:** 25.4s  
**Finished:** 2026-12-03T13:22:30+00:00  

## Data

| engine_itself_has_not_run_on_schedule | engine_ran_on_time_document_not_rewritten | inside_its_own_schedule | its_engine_has_no_schedule | its_engine_s_schedule_is_switched_off | no_engine_in_the_manifest_writes_it | overdue_against_its_own_schedule | per_document_limits | scheduled_engine_document_absent |
|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  | 50 |  |
|  |  | 222 | 66 | 12 | 200 | 130 |  | 18 |
| 1 | 147 |  |  |  |  |  |  |  |

## Log
## A. the monitor's rules file and who receives the notice

- `13:22:04` rules [{"prefix": "data/", "default_max_age_h": 26.0}] | excluded folders 16 | admin-only keys 1 | per-document limits 50
- `13:22:04` excluded folders: ["data/_", "data/_alerts/", "data/_archive/", "data/_skill/archive/", "data/activity-nowcast/snapshots/", "data/ai-commentary/history/", "data/archive/", "data/carry-surface/", "data/crisis-knowledge-base", "data/digest-trends-ai-history/", "data/ecb-hist/", "data/estimate-revisions/", "data/regime-history/", "data/track-record/", "data/track-record/snapshots/", "data/vintage/"]
- `13:22:04` per-document limits by hours: {"30": 23, "14": 8, "2.0": 3, "8": 2, "7": 1, "3": 1, "6": 1, "5": 1, "2000": 1, "200": 1, "28.0": 1, "1000000.0": 1, "10": 1, "168": 1, "720": 1, "1080": 1, "2160": 1, "8760": 1}
- `13:22:04` fields of the rules file: ["admin_only_keys", "data/askdesk-config.json", "data/backtest-summary.json", "data/congress-party-map.json", "data/eventbridge-audit.json", "data/factor-data-cache.json", "data/feedback-summary.json", "data/finviz-signals-state.json", "data/history-api-url.json", "data/history-index.json", "data/ka-analysis.json", "data/ka-config.json", "data/khalid-analysis.json", "data/khalid-config.json", "data/market-internals-history.json", "data/quiver-congress-cache.json", "data/quiver-lobbying-cache.json", "data/regime-decisive-call.json", "data/spx-history-deep.json", "data/system-audit.json", "data/user-trades-stats.json", "data/user-trades.json", "data/user-watchlist.json", "exclude_prefixes", "key_overrides", "last_contract_review", "last_validated", "retired", "rules", "updated_at", "updated_by", "validated_by"]
- `13:22:05` the notice goes to: {"email": 1, "lambda:justhodl-guardrail-notify": 1}
## B. the schedules that really start the engines (read live)

- `13:22:20` 588 scheduled rules, 478 scheduler entries -> 816 engines with a schedule (500 by rule)
- `13:22:20` longest pause between runs, engines by hours: {"<=100": 3, "<=170": 44, "<=24": 650, "<=48": 1, "<=72": 99, ">170": 7, "off": 12}
## C. every not-fresh document against its own engine's schedule

- `13:22:20`      3  INVALID      INVALID_JSON             no engine in the manifest writes it
- `13:22:20`      1  INVALID      INVALID_JSON             its engine has no schedule
- `13:22:20`      1  INVALID      INVALID_JSON             inside its own schedule
- `13:22:20`     18  MISSING      EXPECTED_OUTPUT_MISSING  scheduled engine, document absent
- `13:22:20`     13  MISSING      EXPECTED_OUTPUT_MISSING  its engine has no schedule
- `13:22:20`      3  MISSING      EXPECTED_OUTPUT_MISSING  its engine's schedule is switched off
- `13:22:20`    164  SOURCE_STALE SOURCE_TIME_STALE        no engine in the manifest writes it
- `13:22:20`     64  SOURCE_STALE SOURCE_TIME_STALE        overdue against its own schedule
- `13:22:20`     49  SOURCE_STALE SOURCE_TIME_STALE        inside its own schedule
- `13:22:20`     21  SOURCE_STALE SOURCE_TIME_STALE        its engine has no schedule
- `13:22:20`      2  SOURCE_STALE SOURCE_TIME_STALE        its engine's schedule is switched off
- `13:22:20`    143  UNKNOWN      NO_SOURCE_TIMESTAMP      inside its own schedule
- `13:22:20`     66  UNKNOWN      NO_SOURCE_TIMESTAMP      overdue against its own schedule
- `13:22:20`     31  UNKNOWN      NO_SOURCE_TIMESTAMP      no engine in the manifest writes it
- `13:22:20`     29  UNKNOWN      -                        inside its own schedule
- `13:22:20`     27  UNKNOWN      NO_SOURCE_TIMESTAMP      its engine has no schedule
- `13:22:20`      5  UNKNOWN      NO_SOURCE_TIMESTAMP      its engine's schedule is switched off
- `13:22:20`      4  UNKNOWN      -                        its engine has no schedule
- `13:22:20`      2  UNKNOWN      -                        no engine in the manifest writes it
- `13:22:20`      2  UNKNOWN      -                        its engine's schedule is switched off
- `13:22:20` ALL: {"inside its own schedule": 222, "no engine in the manifest writes it": 200, "overdue against its own schedule": 130, "its engine has no schedule": 66, "scheduled engine, document absent": 18, "its engine's schedule is switched off": 12}
## D. the overdue ones: did the engine itself run

- `13:22:30` engine ran on time, document not rewritten: 147 document(s)
- `13:22:30`     justhodl-morning-intelligence [rate(1 day); pause 24 h; last ran 21 h ago]: 2 doc(s), oldest 5321 h - ing/improvement_log.json, ing/prompt_templates.json
- `13:22:30`     justhodl-nyfed-dealer-survey [rate(7 days); pause 168 h; last ran 45 h ago]: 1 doc(s), oldest 5269 h - dealer-survey.json
- `13:22:30`     justhodl-sec-filing-diff [cron(1 12 * * ? *); pause 24 h; last ran 1 h ago]: 1 doc(s), oldest 4676 h - ilings-cache/company-tickers.json
- `13:22:30`     justhodl-political-stocks [cron(0 14 * * ? *); pause 24 h; last ran 23 h ago]: 1 doc(s), oldest 3858 h - quiver-congress-cache.json
- `13:22:30`     justhodl-ka-metrics [cron(46 13 * * ? *); pause 24 h; last ran 24 h ago]: 1 doc(s), oldest 3404 h - ka-config.json
- `13:22:30`     justhodl-audit-loop [cron(0 13 * * ? *); pause 24 h; last ran 0 h ago]: 1 doc(s), oldest 2891 h - audit/inventory.json
- `13:22:30`     justhodl-ai-brief-router [cron(46 21 * * ? *); cron(0 9 * * ? *); cron(30 10 * * ? *); cron(30 1; pause 11 h; last ran 1 h ago]: 4 doc(s), oldest 2863 h - frontrun-sniffer-history.json, frontrun-sniffer.json, macro-frontrun-sniffer-history.json, macro-frontrun-sniffer.json
- `13:22:30`     justhodl-auction-crisis-ai [cron(10 11 * * ? *); pause 24 h; last ran 2 h ago]: 1 doc(s), oldest 2850 h - auction-crisis-alert-state.json
- `13:22:30`     justhodl-divergence-interpreter [cron(30 13 * * ? *); pause 24 h; last ran 24 h ago]: 1 doc(s), oldest 2847 h - divergence-interpreted-state.json
- `13:22:30`     justhodl-backend-agent [cron(20 9 * * ? *); pause 24 h; last ran 4 h ago]: 2 doc(s), oldest 2822 h - a2a/inbox/claude-audit.json, a2a/inbox/claude.json
- `13:22:30`     justhodl-port-cargo [cron(40 12 * * ? *); pause 24 h; last ran 1 h ago]: 2 doc(s), oldest 2721 h - port-cargo.json, warm/portwatch/layer-choice.json
- `13:22:30`     justhodl-tv-bars [cron(58 23 * * ? *); cron(30 2 * * ? *); cron(52 22 ? * MON-FRI *); pause 21 h; last ran 11 h ago]: 3 doc(s), oldest 2636 h - tv-bars-status.json, warm/tv-bars/_index.json, warm/tv-bars/_state.json
- `13:22:30`     justhodl-src-mirror [rate(24 hours); pause 24 h; last ran 11 h ago]: 1 doc(s), oldest 2606 h - warm/nyfed-research/_manifest.json
- `13:22:30`     justhodl-floor-audit [cron(35 21 ? * MON-FRI *); pause 72 h; last ran 16 h ago]: 1 doc(s), oldest 2525 h - floor-audit/config.json
- `13:22:30`     justhodl-crypto-funding [cron(57 4 * * ? *); pause 24 h; last ran 8 h ago]: 1 doc(s), oldest 2043 h - crypto-funding.json
- `13:22:30`     justhodl-fomc-reaction [cron(46 21 * * ? *); pause 24 h; last ran 16 h ago]: 1 doc(s), oldest 1906 h - fomc-calibration.json
- `13:22:30`     justhodl-foreign-flows [cron(30 21 * * ? *); pause 24 h; last ran 16 h ago]: 2 doc(s), oldest 1858 h - foreign-research/migration.json, gn-flows/releases.json
- `13:22:30`     justhodl-margin-lending [cron(0 16 ? * MON-FRI *); pause 72 h; last ran 21 h ago]: 1 doc(s), oldest 1840 h - history/lev-etf-tilt.json
- `13:22:30`     justhodl-nyfed-pd [cron(36 21 ? * THU,FRI *); pause 144 h; last ran 136 h ago]: 4 doc(s), oldest 1837 h - config/nyfed-pd-spec.json, dealer-research/migration.json, history/nyfed-pd-corp.json, history/nyfed-pd.json
- `13:22:30`     justhodl-official-pulse [cron(3 14 * * ? *); pause 24 h; last ran 23 h ago]: 2 doc(s), oldest 1823 h - official-research/migration.json, providers/h41/WLRRAFOIAL.json
- `13:22:30`     justhodl-liquidity-inflection [cron(8 12 * * ? *); pause 24 h; last ran 1 h ago]: 1 doc(s), oldest 1821 h - composite-snapshots.json
- `13:22:30`     justhodl-daily-report-v3 [rate(1 day); cron(31 15 * * ? *); pause 24 h; last ran 21 h ago]: 3 doc(s), oldest 1815 h - ath.json, fred-cache.json, report.json
- `13:22:30`     justhodl-settlement-fails [cron(30 21 * * ? *); pause 24 h; last ran 16 h ago]: 1 doc(s), oldest 1810 h - fails-research/migration.json
- `13:22:30`     justhodl-credit-stress [cron(0 20 ? * MON-FRI *); pause 72 h; last ran 17 h ago]: 1 doc(s), oldest 1810 h - credit-stress-history.json
- `13:22:30`     justhodl-insider-aggregate [cron(30 22 ? * MON-FRI *); pause 72 h; last ran 15 h ago]: 1 doc(s), oldest 1809 h - insider-aggregate-history.json
- `13:22:30`     justhodl-global-flow-desk [cron(37 23 ? * MON-FRI *); pause 72 h; last ran 14 h ago]: 2 doc(s), oldest 1809 h - flow-desk-research/migration.json, history/global-flow-desk.json
- `13:22:30`     justhodl-khalid-adaptive [cron(20 14 ? * * *); pause 24 h; last ran 23 h ago]: 1 doc(s), oldest 1809 h - khalid-adaptive-history.json
- `13:22:30`     justhodl-backfill-orchestrator [cron(44 6 * * ? *); pause 24 h; last ran 7 h ago]: 1 doc(s), oldest 1804 h - audit/treasury-fiscal-backfill-v2.json
- `13:22:30`     justhodl-alpha-compass [cron(52 23 * * ? *); pause 24 h; last ran 13 h ago]: 2 doc(s), oldest 1801 h - alpha-compass-history.json, alpha-research/migration-compass.json
- `13:22:30`     justhodl-alpha-daily-brief [cron(26 12 * * ? *); pause 24 h; last ran 1 h ago]: 1 doc(s), oldest 1798 h - alpha-research/migration-brief.json
- `13:22:30`     justhodl-liquidity-reversal [cron(25 4 * * ? *); pause 24 h; last ran 9 h ago]: 1 doc(s), oldest 1797 h - reversal-research/migration.json
- `13:22:30`     justhodl-eurodollar-plumbing [cron(2 12 * * ? *); pause 24 h; last ran 1 h ago]: 1 doc(s), oldest 1795 h - funding-research/migration.json
- `13:22:30`     justhodl-yen-carry [cron(2 12 * * ? *); pause 24 h; last ran 1 h ago]: 1 doc(s), oldest 1794 h - yen-research/migration.json
- `13:22:30`     justhodl-carry-surface [cron(16 13 * * ? *); pause 24 h; last ran 0 h ago]: 1 doc(s), oldest 1793 h - carry-research/migration.json
- `13:22:30`     justhodl-etf-true-flows [cron(45 15 * * ? *); pause 24 h; last ran 21 h ago]: 3 doc(s), oldest 1792 h - etf-research/migration.json, etf-shares-history.json, etf-shares-snapshots/latest.json
- `13:22:30`     justhodl-capital-inflows [cron(20 23 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1792 h - tic-research/migration.json
- `13:22:30`     justhodl-capital-flow [cron(30 16 * * ? *); pause 24 h; last ran 21 h ago]: 1 doc(s), oldest 1791 h - capital-flow-history.json
- `13:22:30`     justhodl-tic-flows [cron(45 21 * * ? *); pause 24 h; last ran 16 h ago]: 1 doc(s), oldest 1790 h - tic-view/migration.json
- `13:22:30`     justhodl-risk-regime [cron(8 22 * * ? *); pause 24 h; last ran 15 h ago]: 1 doc(s), oldest 1787 h - risk-regime-state.json
- `13:22:30`     justhodl-vrp [cron(6 23 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1785 h - vrp-history.json
- `13:22:30`     justhodl-market-extremes [cron(11 23 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1785 h - market-extremes-history.json
- `13:22:30`     justhodl-13f-positions [cron(21 16 * * ? *); cron(40 15 * * ? *); pause 23 h; last ran 21 h ago]: 3 doc(s), oldest 1785 h - 13f-cusip-map.json, 13f-price-anchors.json, 13f-state/first-seen.json
- `13:22:30`     justhodl-stress-index [cron(5 15 * * ? *); pause 24 h; last ran 22 h ago]: 1 doc(s), oldest 1778 h - jsi-overlay-history.json
- `13:22:30`     justhodl-global-stress [cron(35 19 * * ? *); pause 24 h; last ran 18 h ago]: 1 doc(s), oldest 1776 h - gsi-dim-history.json
- `13:22:30`     justhodl-vol-surface [cron(30 13 * * ? *); pause 24 h; last ran 24 h ago]: 1 doc(s), oldest 1770 h - vol-surface-history.json
- `13:22:30`     justhodl-capitulation [cron(52 15 * * ? *); pause 24 h; last ran 21 h ago]: 1 doc(s), oldest 1768 h - capitulation-history.json
- `13:22:30`     justhodl-retail-sentiment [cron(10 19 * * ? *); pause 24 h; last ran 18 h ago]: 3 doc(s), oldest 1765 h - retail-alert-state.json, retail-alerts.json, retail-attention-history.json
- `13:22:30`     justhodl-tail-risk [cron(35 21 * * ? *); pause 24 h; last ran 15 h ago]: 1 doc(s), oldest 1762 h - tail-risk-history.json
- `13:22:30`     justhodl-etf-global-desk [cron(5 23 * * ? *); pause 24 h; last ran 14 h ago]: 2 doc(s), oldest 1762 h - etf-desk-research/migration.json, etf-flow-hist/_index.json
- `13:22:30`     justhodl-flow-lookthrough [cron(15 23 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1761 h - impact/etf-holdings-index.json
- `13:22:30`     justhodl-cycle-clock [cron(30 23 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1760 h - cycle-clock-history.json
- `13:22:30`     justhodl-capital-flow-radar [cron(30 22 * * ? *); pause 24 h; last ran 15 h ago]: 1 doc(s), oldest 1753 h - provider-flow-research/migration.json
- `13:22:30`     justhodl-etf-constituents [cron(45 22 * * ? *); pause 24 h; last ran 14 h ago]: 1 doc(s), oldest 1751 h - etf-holdings-research/migration.json
- `13:22:30`     justhodl-share-flows [cron(35 13 * * ? *); pause 24 h; last ran 24 h ago]: 1 doc(s), oldest 1642 h - share-flows.json
- `13:22:30`     justhodl-estimate-revisions [cron(1 12 * * ? *); pause 24 h; last ran 1 h ago]: 2 doc(s), oldest 1604 h - estimate-revisions.json, ate-revisions/state.json
- `13:22:30`     justhodl-catalyst-clusters [cron(15 14 * * ? *); pause 24 h; last ran 23 h ago]: 1 doc(s), oldest 1602 h - catalyst-clusters.json
- `13:22:30`     justhodl-ticket-ai-rationale [cron(5 15 * * ? *); pause 24 h; last ran 22 h ago]: 1 doc(s), oldest 1580 h - trade-tickets-ai-rationale.json
- `13:22:30`     justhodl-trade-ticket-monitor [cron(10 20 ? * MON-FRI *); pause 72 h; last ran 15 h ago]: 1 doc(s), oldest 1578 h - trade-monitor-snapshots.json
- `13:22:30`     justhodl-position-sizer [cron(9 6 * * ? *); pause 24 h; last ran 7 h ago]: 1 doc(s), oldest 1544 h - position-sizing.json
- `13:22:30`     justhodl-contract-gate [cron(0 13 * * ? *); pause 24 h; last ran 0 h ago]: 1 doc(s), oldest 1334 h - g/engine-contracts.json
- `13:22:30`     justhodl-research-backtest [cron(2 11 * * ? *); pause 24 h; last ran 2 h ago]: 1 doc(s), oldest 1244 h - tics/backtest_results.json
- `13:22:30`     justhodl-history-snapshotter [cron(5 13 * * ? *); pause 24 h; last ran 0 h ago]: 1 doc(s), oldest 1240 h - history-index.json
- `13:22:30`     justhodl-sovereign-fiscal [cron(10 7 * * ? *); pause 24 h; last ran 6 h ago]: 1 doc(s), oldest 1147 h - treasury-auctions.json
- `13:22:30`     justhodl-dark-pool [cron(31 23 ? * MON-FRI *); pause 72 h; last ran 14 h ago]: 1 doc(s), oldest 1138 h - dark-pool.json
- `13:22:30`     justhodl-causality-scanner [cron(8 14 * * ? *); pause 24 h; last ran 23 h ago]: 1 doc(s), oldest 1025 h - causality-discoveries.json
- `13:22:30`     justhodl-positioning-analog [cron(40 22 * * ? *); pause 24 h; last ran 15 h ago]: 1 doc(s), oldest 921 h - positioning-analog.json
- `13:22:30`     justhodl-signal-genealogy [cron(40 6 * * ? *); pause 24 h; last ran 6 h ago]: 2 doc(s), oldest 858 h - signal-genealogy-research/cache/current.json, signal-genealogy-research/current.json
- `13:22:30`     justhodl-factor-decomposition [cron(0 6 ? * SUN *); pause 168 h; last ran 103 h ago]: 1 doc(s), oldest 602 h - factor-data-cache.json
- `13:22:30`     justhodl-china-liquidity [cron(30 14 ? * MON-FRI *); pause 72 h; last ran 23 h ago]: 3 doc(s), oldest 497 h - china-liquidity-history.json, china-liquidity.json, afre-flow-cache.json
- `13:22:30`     justhodl-sec-10kq [cron(7 5 * * ? *); pause 24 h; last ran 8 h ago]: 1 doc(s), oldest 411 h - 10kq-filings.json
- `13:22:30` ENGINE ITSELF HAS NOT RUN on schedule: 1 document(s)
- `13:22:30`     justhodl-miss-calibrator [cron(15 9 ? * MON *); pause 168 h; last ran 1145 h ago]: 1 doc(s), oldest 1140 h - miss-calibrator-proposals.json
## E. the other groups, in brief

- `13:22:30` its engine's schedule is switched off: 12 document(s); age median 14.94 h, under 48 h: 5, over 30 days: 2
- `13:22:30`     engines: justhodl-crypto-intel (2), justhodl-ici-flows (2), justhodl-khalid-metrics (2), justhodl-sec-8k (1), justhodl-bloomberg-v8 (1), justhodl-microcap-float-squeeze (1), justhodl-engine-robustness (1), justhodl-kill-switch (1), justhodl-transcript-indexer (1)
- `13:22:30`     written in the last 48 h: crypto-intel-history.json (7 h), o-intel.json (7 h), microcap-float-squeeze.json (10 h), bloomberg-report.json (15 h), khalid-analysis.json (21 h)
- `13:22:30` its engine has no schedule: 66 document(s); age median 2031.4 h, under 48 h: 17, over 30 days: 36
- `13:22:30`     engines: justhodl-a2a-bus (8), justhodl-fleet-auditor (3), justhodl-tape-truth (3), justhodl-tv-notes-ingest (3), justhodl-activist-filings-scanner (2), justhodl-alert-router (2), justhodl-asymmetric-scorer (2), justhodl-bottleneck-research (2), justhodl-earnings (2), justhodl-soma-cusip (2), justhodl-activist-13d (1), justhodl-ai-council (1), justhodl-tenor-signal-interpreter (1), justhodl-calibration-snapshot (1), justhodl-earnings-pead (1), justhodl-eurostat-history (1), justhodl-eps-revision-velocity (1), justhodl-fed-speak (1), justhodl-feedback (1), justhodl-industry-case (1), justhodl-options-flow-scanner (1), justhodl-regime-composite (1), justhodl-revenue-acceleration (1), justhodl-synthetic-monitor (1), justhodl-wealth-plan (1), justhodl-ecb-full-catalog (1), justhodl-equity-research (1), justhodl-guardrail-notify (1), justhodl-ml-predictions (1), justhodl-nobrainer-tracker (1), justhodl-position-monitor (1), justhodl-reports-builder (1), justhodl-screener-alerts (1), justhodl-signal-portfolio (1), justhodl-watchlist-debate (1), ecb-data-daily-updater (1), justhodl-activist-radar (1), justhodl-biotech-catalysts (1), justhodl-earnings-transcripts (1), justhodl-ipo-calendar (1), justhodl-prediction-markets (1), justhodl-regsho (1), justhodl-retail-attention (1), justhodl-sentiment-surveys (1), justhodl-usaspending (1)
- `13:22:30`     written in the last 48 h: ops/guardrails/latest.json (5 h), options-flow-scanner.json (10 h), olio/signal-portfolio-history.json (10 h), regime-composite-history.json (15 h), synthetic-monitor-prev.json (15 h), olio/nobrainer-tracker-state.json (15 h), ts/scorecard.json (15 h), olio/position-monitor-state.json (17 h), bottleneck-pressure-history.json (18 h), bottleneck-prev-state.json (18 h), revenue-acceleration.json (21 h), activist-filings.json (21 h), eps-revision-velocity.json (21 h), fed-speak-state.json (21 h), ner/alert-state.json (22 h), y-research/shared/constituents.json (23 h), earnings-pead.json (24 h)
- `13:22:30` no engine in the manifest writes it: 200 document(s); age median 1803.72 h, under 48 h: 6, over 30 days: 185
- `13:22:30`     engines: ? (200)
- `13:22:30`     written in the last 48 h: strength.json (4 h), global-flow-map-funds.json (8 h), global-flow-map-history.json (8 h), global-flow-map.json (8 h), credit-before-equity-funds.json (9 h), 13f-etf-classes-learned.json (39 h)
- `13:22:30` inside its own schedule: 222 | {"pause 73-170 h": 50, "pause <=24 h": 135, "pause over 170 h": 7, "pause 25-72 h": 30}
- `13:22:30`     daily engines counted not fresh although inside their schedule (state / reason): {"UNKNOWN/NO_SOURCE_TIMESTAMP": 106, "UNKNOWN/None": 22, "SOURCE_STALE/SOURCE_TIME_STALE": 6, "INVALID/INVALID_JSON": 1}
- `13:22:30` SUMMARY: 1583 tracked, 935 fresh by the flat limit; of the 648 others: 222 are inside their own engine's schedule, 148 are overdue or absent with a live schedule, 278 belong to engines with no live schedule or no known writer
- `13:22:30` ✅ read complete

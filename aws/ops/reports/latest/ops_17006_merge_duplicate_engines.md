## 1. the reader reads the stronger engine

**Status:** success  
**Duration:** 92.8s  
**Finished:** 2026-12-24T03:53:39+00:00  

## Data

| engines | files_kept | problems | switched_off_now |
|---|---|---|---|
| 18 | 31 | 0 | 19 |

## Log
- `03:52:06` ✅ main carries market-machine 1.3.0
- `03:52:13` ✅ market machine ran: flow 74.7, [{"name": "Smart money in the S&P 500 (funds, futures, tape)", "source": "smart-money-footprints/assets.json", "support_0_100": 62.5, "detail": "footprint +25 of 100, buying, from 4 readings", "found": true}]
- `03:52:17` ✅ risk sizer with the two week limit on the debate answers: {"ok": true, "validation_only": true, "schema_version": "3.0", "status": "NO_IDEAS", "artifact_size_bytes": 11743}
- `03:52:50` ✅ justhodl-leaders ran again: 101 funds with a current flow from the issuers
- `03:53:33` ✅ justhodl-strength ran again: 119 funds with a current flow from the issuers
## 2. the engines

- `03:53:33` ✅ justhodl-accum-composite: rule justhodl-accum-composite-daily DISABLED; schedule justhodl-accum-composite-daily DISABLED. Why: same job as justhodl-smart-money-footprints (who is buying a stock); its two main inputs are withheld, so it has scored no name. Its one reader, justhodl-market-machine 1.3.0, now reads the footprints
- `03:53:34` ✅ justhodl-distribution-composite: rule justhodl-distribution-composite-daily DISABLED; schedule justhodl-distribution-composite-daily DISABLED. Why: the selling side of the same: justhodl-smart-money-footprints shows selling too; no engine reads it
- `03:53:34` ✅ justhodl-bloomberg-v8: schedule justhodl-bloomberg-v8-hourly DISABLED; fan-out daily-17utc. Why: an older copy of the daily report (justhodl-daily-report-v3); no page and no engine reads data/bloomberg-report.json
- `03:53:34` ✅ justhodl-powell-pivot: schedule justhodl-powell-pivot-4h DISABLED. Why: same job as justhodl-cb-stance and justhodl-fed-speak (the Fed's tone); no page or engine reads it and it has had no speech to compare
- `03:53:34` ✅ justhodl-chart-vision: rule chart-vision-daily DISABLED. Why: chart patterns come from the engines behind the consolidation and patterns pages; every one of its reads ends in no price data; no engine reads it
- `03:53:35` ✅ justhodl-flow-anomaly-detector: rule justhodl-flow-anomaly-detector-daily DISABLED. Why: fund flows and their extremes come from the ETF banks behind institutional-money.html; its source stopped and it has published an empty list; its one reader, the alert router, treats an empty list as nothing to send
- `03:53:35` ✅ justhodl-theme-cascade-backtest: rule justhodl-theme-cascade-backtest-daily DISABLED. Why: its own words: no predictive validation; no page or engine reads it
- `03:53:35` ✅ justhodl-ml-predictions: fan-out 4hourly. Why: its last file is from April 23, 2026 though it runs every day; justhodl-return-outlook answers the same question with a record since 1871. Two engines still open the old file and take nothing from it
- `03:53:35` ✅ justhodl-forced-selling-bounce: rule justhodl-forced-selling-bounce-sched DISABLED; schedule justhodl-forced-selling-bounce-30min DISABLED. Why: same job as justhodl-capitulation and justhodl-bottom (a bounce after forced selling); nearly every reading under its five conditions is empty, so its QUIET says nothing; no page or engine reads it
- `03:53:36` ✅ justhodl-smart-wake: rule justhodl-smart-wake-hourly DISABLED. Why: it turned extra daytime runs on when the VIX was high. Every engine now runs once a day, so all it did was switch on second triggers of six engines (ops 17008 turns those off); no page or engine reads it
- `03:53:36` ✅ justhodl-position-sizer: rule justhodl-position-sizer-6h DISABLED. Why: same job as justhodl-risk-sizer and justhodl-position-sizer-v2; it has written nothing since September 29 though it runs every day; no engine reads it
- `03:53:36` ✅ justhodl-dealer-gex: rule justhodl-dealer-gex-hourly DISABLED; rule justhodl-dealer-gex-sched DISABLED. Why: same job as justhodl-gamma-vol (data/dealer-gamma.json, free option chains); its paid option source ended and it has written nothing since December 7
- `03:53:37` ✅ justhodl-polygon-options-flow: rule justhodl-polygon-options-flow-hourly DISABLED. Why: option flow comes from justhodl-options-flow and the options bank (free chains); its paid source ended and it has written nothing since December 10
- `03:53:37` ✅ justhodl-etf-constituents: rule justhodl-etf-constituents-daily DISABLED. Why: fund holdings come from justhodl-etf-bank and justhodl-etf-issuers (the issuers' own files); its paid source ended and it has written nothing since December 10
- `03:53:37` ✅ justhodl-etf-fund-flows: rule justhodl-etf-fund-flows-daily DISABLED. Why: fund flows come from justhodl-etf-universe (the issuers' daily share counts); its paid source ended and it has written nothing since December 10. Its two live readers, justhodl-leaders and justhodl-strength, now read the ETF universe
- `03:53:38` ✅ justhodl-flows-ai-analysis: rule justhodl-flows-ai-analysis-daily DISABLED. Why: wrote an AI text on the two engines above; nothing new since December 10
- `03:53:38` ✅ justhodl-stealth-flow: schedule justhodl-stealth-flow-daily DISABLED. Why: looked for quiet buying in the same stopped flows; its list is empty every day by its own rule and it logs no signal; no engine reads it
- `03:53:38` ✅ justhodl-watchlist-debate: fan-out daily-eve. Why: an AI debate that has written nothing since July 14; the position sizer no longer counts it
## 3. the lists

- `03:53:38` ✅ config/fanout-manifest.json: 3 lines changed
- `03:53:38` ✅ config/schedule-manifest.json: 15 lines changed
- `03:53:39` ✅ data/_freshness-manifest.json: 31 lines changed
- `03:53:39` WAY BACK justhodl-accum-composite: aws events enable-rule --name justhodl-accum-composite-daily
- `03:53:39` WAY BACK justhodl-distribution-composite: aws events enable-rule --name justhodl-distribution-composite-daily
- `03:53:39` WAY BACK justhodl-bloomberg-v8: put it back in the fan-out tick daily-17utc
- `03:53:39` WAY BACK justhodl-powell-pivot: aws scheduler update-schedule --name justhodl-powell-pivot-4h --state ENABLED with the saved settings
- `03:53:39` WAY BACK justhodl-chart-vision: aws events enable-rule --name chart-vision-daily
- `03:53:39` WAY BACK justhodl-flow-anomaly-detector: aws events enable-rule --name justhodl-flow-anomaly-detector-daily
- `03:53:39` WAY BACK justhodl-theme-cascade-backtest: aws events enable-rule --name justhodl-theme-cascade-backtest-daily
- `03:53:39` WAY BACK justhodl-ml-predictions: put it back in the fan-out tick 4hourly
- `03:53:39` WAY BACK justhodl-forced-selling-bounce: aws events enable-rule --name justhodl-forced-selling-bounce-sched
- `03:53:39` WAY BACK justhodl-smart-wake: aws events enable-rule --name justhodl-smart-wake-hourly
- `03:53:39` WAY BACK justhodl-position-sizer: aws events enable-rule --name justhodl-position-sizer-6h
- `03:53:39` WAY BACK justhodl-dealer-gex: aws events enable-rule --name justhodl-dealer-gex-hourly
- `03:53:39` WAY BACK justhodl-dealer-gex: aws events enable-rule --name justhodl-dealer-gex-sched
- `03:53:39` WAY BACK justhodl-polygon-options-flow: aws events enable-rule --name justhodl-polygon-options-flow-hourly
- `03:53:39` WAY BACK justhodl-etf-constituents: aws events enable-rule --name justhodl-etf-constituents-daily
- `03:53:39` WAY BACK justhodl-etf-fund-flows: aws events enable-rule --name justhodl-etf-fund-flows-daily
- `03:53:39` WAY BACK justhodl-flows-ai-analysis: aws events enable-rule --name justhodl-flows-ai-analysis-daily
- `03:53:39` WAY BACK justhodl-stealth-flow: aws scheduler update-schedule --name justhodl-stealth-flow-daily --state ENABLED with the saved settings
- `03:53:39` WAY BACK justhodl-watchlist-debate: put it back in the fan-out tick daily-eve
- `03:53:39` Backups: s3://justhodl-ops-private-857687956942/backups/merge-engines-20261224T035205Z/

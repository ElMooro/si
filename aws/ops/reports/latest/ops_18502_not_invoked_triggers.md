# ops 18502 - what starts the 20 not-invoked owners of stale outputs, is it on, when did it last run (8 days; read-only)

**Status:** success  
**Duration:** 18.4s  
**Finished:** 2026-12-25T11:30:35+00:00  

## Data

| disabled | n_daily_trigger_on_but_silent | n_errors | n_no_trigger | n_trigger_disabled | n_weekly_or_monthly | no_trigger | silent_dailies |
|---|---|---|---|---|---|---|---|
| accum-composite (justhodl-accum-composite-daily DISABLED; justhodl-accum-composite-daily DISABLED);bloomberg-v8 (justhodl-bloomberg-v8-hourly DISABLED);chart-vision (chart-vision-daily DISABLED);distribution-composite (justhodl-distribution-composite-daily DISABLED; justhodl-distribution-composite-daily DISABLED);forced-selling-bounce (justhodl-forced-selling-bounce-sched DISABLED; justhodl-forced | 0 | 0 | 0 | 9 | 11 |  |  |

## Log
## 0. every EventBridge Scheduler schedule, by target function (one list, read once)

- `11:30:17` 604 schedules listed
- `11:30:23` _health/cadence-manifest.json: 0 trigger rows, generated None
## A. the 20 suspects

- `11:30:24` accum-composite [x86_64, modified 2026-12-24T00:29]: triggers [["rule", "justhodl-accum-composite-daily", "DISABLED", "cron(30 21 * * ? *)"], ["schedule", "justhodl-accum-composite-daily", "DISABLED", "cron(30 21 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 1/0
- `11:30:25` alpha-calibrator [x86_64, modified 2026-12-24T10:12]: triggers [["schedule", "alpha-calibrator-sched", "ENABLED", "cron(0 9 ? * SUN *)"]] | cadence rows 0 | per day I/E: 12-20 1/0, 12-24 1/0
- `11:30:25` bagger-engine [x86_64, modified 2026-12-23T23:39]: triggers [["rule", "bagger-engine-weekly", "ENABLED", "cron(0 12 ? * SUN *)"]] | cadence rows 0 | per day I/E: 12-20 1/0, 12-24 1/0
- `11:30:26` bloomberg-v8 [arm64, modified 2026-12-24T10:15]: triggers [["schedule", "justhodl-bloomberg-v8-hourly", "DISABLED", "cron(48 13 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:26` brain-compiler [x86_64, modified 2026-12-24T00:33]: triggers [["rule", "justhodl-brain-compiler-monthly", "ENABLED", "cron(0 6 1 * ? *)"]] | cadence rows 0 | per day I/E: 12-19 1/0, 12-22 1/0, 12-24 1/0
- `11:30:27` chart-vision [x86_64, modified 2026-12-07T21:12]: triggers [["rule", "chart-vision-daily", "DISABLED", "cron(0 16 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:27` distribution-composite [x86_64, modified 2026-12-24T00:37]: triggers [["rule", "justhodl-distribution-composite-daily", "DISABLED", "cron(0 22 * * ? *)"], ["schedule", "justhodl-distribution-composite-daily", "DISABLED", "cron(0 22 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 1/0
- `11:30:28` fi-census [x86_64, modified 2026-12-25T03:24]: triggers [["schedule", "fi-census-sched", "ENABLED", "cron(0 7 2,16 * ? *)"]] | cadence rows 0 | per day I/E: 12-24 1/0
- `11:30:28` forced-selling-bounce [x86_64, modified 2026-09-20T18:39]: triggers [["rule", "justhodl-forced-selling-bounce-sched", "DISABLED", "cron(56 23 ? * MON-FRI *)"], ["schedule", "justhodl-forced-selling-bounce-30min", "DISABLED", "cron(50 21 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:29` fundamental-census [x86_64, modified 2026-12-23T23:54]: triggers [["schedule", "fundamental-census-sched", "ENABLED", "cron(0 6 1,15 * ? *)"]] | cadence rows 0 | per day I/E: 12-24 1/0
- `11:30:29` inventory-drawdown [x86_64, modified 2026-12-25T03:40]: triggers [["rule", "justhodl-inventory-drawdown-weekly", "ENABLED", "cron(30 23 ? * TUE *)"], ["schedule", "inventory-drawdown-sched", "DISABLED", "cron(30 23 ? * TUE *)"]] | cadence rows 0 | per day I/E: 12-22 1/0, 12-23 1/0
- `11:30:30` nyfed-dealer-survey [x86_64, modified 2026-12-24T02:16]: triggers [["rule", "justhodl-nyfed-dealer-survey-weekly", "ENABLED", "rate(7 days)"]] | cadence rows 0 | per day I/E: 12-22 1/0, 12-24 1/0
- `11:30:30` powell-pivot [x86_64, modified 2026-09-09T03:34]: triggers [["schedule", "justhodl-powell-pivot-4h", "DISABLED", "cron(0 20 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:30` sellside-views [x86_64, modified 2026-12-07T22:14]: triggers [["rule", "sellside-views-mwf", "ENABLED", "cron(4 14 ? * MON,WED,FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-23 1/0
- `11:30:31` signal-halflife [x86_64, modified 2026-12-23T21:33]: triggers [["rule", "signal-halflife-weekly", "ENABLED", "cron(0 6 ? * MON *)"]] | cadence rows 0 | per day I/E: 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:32` smart-wake [x86_64, modified 2026-09-09T01:57]: triggers [["rule", "justhodl-smart-wake-hourly", "DISABLED", "cron(10 11 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:32` spx-beaters [x86_64, modified 2026-12-24T11:05]: triggers [["schedule", "justhodl-spx-beaters-weekly", "ENABLED", "cron(36 14 ? * SAT *)"]] | cadence rows 0 | per day I/E: 12-19 1/0, 12-24 1/0
- `11:30:32` stealth-flow [x86_64, modified 2026-12-22T03:42]: triggers [["schedule", "justhodl-stealth-flow-daily", "DISABLED", "cron(35 21 ? * * *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:33` theme-cascade-backtest [x86_64, modified 2026-12-22T03:46]: triggers [["rule", "justhodl-theme-cascade-backtest-daily", "DISABLED", "cron(53 22 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:30:33` whales [x86_64, modified 2026-12-24T02:40]: triggers [["schedule", "justhodl-whales-weekly", "ENABLED", "cron(10 13 ? * MON *)"]] | cadence rows 0 | per day I/E: 12-21 1/0, 12-24 5/0
## B. controls (dailies known to run)

- `11:30:34` CONTROL unemployment [arm64, modified 2026-12-25T04:33]: triggers [["schedule", "justhodl-unemployment-daily", "ENABLED", "cron(40 16 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 2/0, 12-23 1/0, 12-24 1/0
- `11:30:34` CONTROL gdelt-sentiment [x86_64, modified 2026-12-24T02:08]: triggers [["rule", "justhodl-gdelt-sentiment-30min", "ENABLED", "cron(43 3 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 2/0, 12-25 1/0
- `11:30:35` CONTROL history-snapshotter [x86_64, modified 2026-12-24T02:10]: triggers [["rule", "justhodl-history-snapshotter-daily", "ENABLED", "cron(5 13 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 2/0
## C. reading

- `11:30:35` daily_trigger_on_but_silent (0): -
- `11:30:35` no_trigger (0): -
- `11:30:35` trigger_disabled (9): accum-composite (justhodl-accum-composite-daily DISABLED; justhodl-accum-composite-daily DISABLED); bloomberg-v8 (justhodl-bloomberg-v8-hourly DISABLED); chart-vision (chart-vision-daily DISABLED); distribution-composite (justhodl-distribution-composite-daily DISABLED; justhodl-distribution-composite-daily DISABLED); forced-selling-bounce (justhodl-forced-selling-bounce-sched DISABLED; justhodl-forced-selling-bounce-30min DISABLED); powell-pivot (justhodl-powell-pivot-4h DISABLED); smart-wake (justhodl-smart-wake-hourly DISABLED); stealth-flow (justhodl-stealth-flow-daily DISABLED); theme-cascade-backtest (justhodl-theme-cascade-backtest-daily DISABLED)
- `11:30:35` weekly_or_monthly (11): alpha-calibrator (cron(0 9 ? * SUN *)); bagger-engine (cron(0 12 ? * SUN *)); brain-compiler (cron(0 6 1 * ? *)); fi-census (cron(0 7 2,16 * ? *)); fundamental-census (cron(0 6 1,15 * ? *)); inventory-drawdown (cron(30 23 ? * TUE *)); nyfed-dealer-survey (rate(7 days)); sellside-views (cron(4 14 ? * MON,WED,FRI *)); signal-halflife (cron(0 6 ? * MON *)); spx-beaters (cron(36 14 ? * SAT *)); whales (cron(10 13 ? * MON *))
- `11:30:35` errors (0): -
- `11:30:35` 9 engine(s) have only DISABLED triggers: accum-composite (justhodl-accum-composite-daily DISABLED; justhodl-accum-composite-daily DISABLED); bloomberg-v8 (justhodl-bloomberg-v8-hourly DISABLED); chart-vision (chart-vision-daily DISABLED); distribution-composite (justhodl-distribution-composite-daily DISABLED; justhodl-distribution-composite-daily DISABLED); forced-selling-bounce (justhodl-forced-selling-bounce-sched DISABLED; justhodl-forced-selling-bounce-30min DISABLED); powell-pivot (justhodl-powell-pivot-4h DISABLED); smart-wake (justhodl-smart-wake-hourly DISABLED); stealth-flow (justhodl-stealth-flow-daily DISABLED); theme-cascade-backtest (justhodl-theme-cascade-backtest-daily DISABLED) | of these 9 are in config/retired-engines.json (switched off on purpose): accum-composite, bloomberg-v8, chart-vision, distribution-composite, forced-selling-bounce, powell-pivot, smart-wake, stealth-flow, theme-cascade-backtest
- `11:30:35` every disabled one is a retired engine; their daily 1-invocation rows are the fleet redeploys' smoke tests (the deploy helper invokes each function once), which is what kept their outputs looking fresh
- `11:30:35` ✅ read 20 suspects + 3 controls; silent dailies 0, no trigger 0, disabled 9, weekly/monthly 11

# ops 18502 - what starts the 20 not-invoked owners of stale outputs, is it on, when did it last run (8 days; read-only)

**Status:** failure  
**Duration:** 11.4s  
**Finished:** 2026-12-25T11:28:02+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18502_not_invoked_triggers.py", line 199, in main
    r.kv(**{k: str(len(v)) for k, v in findings.items()}, silent_dailies=";".join(findings["daily_trigger_on_but_silent"])[:900],
TypeError: ops_report.Report.kv() got multiple values for keyword argument 'no_trigger'

```

## Log
## 0. every EventBridge Scheduler schedule, by target function (one list, read once)

- `11:27:51` 604 schedules listed
- `11:27:53` _health/cadence-manifest.json: 0 trigger rows, generated None
## A. the 20 suspects

- `11:27:54` accum-composite [x86_64, modified 2026-12-24T00:29]: triggers [["rule", "justhodl-accum-composite-daily", "DISABLED", "cron(30 21 * * ? *)"], ["schedule", "justhodl-accum-composite-daily", "DISABLED", "cron(30 21 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 1/0
- `11:27:54` alpha-calibrator [x86_64, modified 2026-12-24T10:12]: triggers [["schedule", "alpha-calibrator-sched", "ENABLED", "cron(0 9 ? * SUN *)"]] | cadence rows 0 | per day I/E: 12-20 1/0, 12-24 1/0
- `11:27:54` bagger-engine [x86_64, modified 2026-12-23T23:39]: triggers [["rule", "bagger-engine-weekly", "ENABLED", "cron(0 12 ? * SUN *)"]] | cadence rows 0 | per day I/E: 12-20 1/0, 12-24 1/0
- `11:27:55` bloomberg-v8 [arm64, modified 2026-12-24T10:15]: triggers [["schedule", "justhodl-bloomberg-v8-hourly", "DISABLED", "cron(48 13 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:55` brain-compiler [x86_64, modified 2026-12-24T00:33]: triggers [["rule", "justhodl-brain-compiler-monthly", "ENABLED", "cron(0 6 1 * ? *)"]] | cadence rows 0 | per day I/E: 12-19 1/0, 12-22 1/0, 12-24 1/0
- `11:27:55` chart-vision [x86_64, modified 2026-12-07T21:12]: triggers [["rule", "chart-vision-daily", "DISABLED", "cron(0 16 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:56` distribution-composite [x86_64, modified 2026-12-24T00:37]: triggers [["rule", "justhodl-distribution-composite-daily", "DISABLED", "cron(0 22 * * ? *)"], ["schedule", "justhodl-distribution-composite-daily", "DISABLED", "cron(0 22 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 1/0
- `11:27:56` fi-census [x86_64, modified 2026-12-25T03:24]: triggers [["schedule", "fi-census-sched", "ENABLED", "cron(0 7 2,16 * ? *)"]] | cadence rows 0 | per day I/E: 12-24 1/0
- `11:27:56` forced-selling-bounce [x86_64, modified 2026-09-20T18:39]: triggers [["rule", "justhodl-forced-selling-bounce-sched", "DISABLED", "cron(56 23 ? * MON-FRI *)"], ["schedule", "justhodl-forced-selling-bounce-30min", "DISABLED", "cron(50 21 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:57` fundamental-census [x86_64, modified 2026-12-23T23:54]: triggers [["schedule", "fundamental-census-sched", "ENABLED", "cron(0 6 1,15 * ? *)"]] | cadence rows 0 | per day I/E: 12-24 1/0
- `11:27:57` inventory-drawdown [x86_64, modified 2026-12-25T03:40]: triggers [["rule", "justhodl-inventory-drawdown-weekly", "ENABLED", "cron(30 23 ? * TUE *)"], ["schedule", "inventory-drawdown-sched", "DISABLED", "cron(30 23 ? * TUE *)"]] | cadence rows 0 | per day I/E: 12-22 1/0, 12-23 1/0
- `11:27:57` nyfed-dealer-survey [x86_64, modified 2026-12-24T02:16]: triggers [["rule", "justhodl-nyfed-dealer-survey-weekly", "ENABLED", "rate(7 days)"]] | cadence rows 0 | per day I/E: 12-22 1/0, 12-24 1/0
- `11:27:58` powell-pivot [x86_64, modified 2026-09-09T03:34]: triggers [["schedule", "justhodl-powell-pivot-4h", "DISABLED", "cron(0 20 ? * MON-FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:58` sellside-views [x86_64, modified 2026-12-07T22:14]: triggers [["rule", "sellside-views-mwf", "ENABLED", "cron(4 14 ? * MON,WED,FRI *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-21 1/0, 12-23 1/0
- `11:27:58` signal-halflife [x86_64, modified 2026-12-23T21:33]: triggers [["rule", "signal-halflife-weekly", "ENABLED", "cron(0 6 ? * MON *)"]] | cadence rows 0 | per day I/E: 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:59` smart-wake [x86_64, modified 2026-09-09T01:57]: triggers [["rule", "justhodl-smart-wake-hourly", "DISABLED", "cron(10 11 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:27:59` spx-beaters [x86_64, modified 2026-12-24T11:05]: triggers [["schedule", "justhodl-spx-beaters-weekly", "ENABLED", "cron(36 14 ? * SAT *)"]] | cadence rows 0 | per day I/E: 12-19 1/0, 12-24 1/0
- `11:27:59` stealth-flow [x86_64, modified 2026-12-22T03:42]: triggers [["schedule", "justhodl-stealth-flow-daily", "DISABLED", "cron(35 21 ? * * *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:28:00` theme-cascade-backtest [x86_64, modified 2026-12-22T03:46]: triggers [["rule", "justhodl-theme-cascade-backtest-daily", "DISABLED", "cron(53 22 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0
- `11:28:00` whales [x86_64, modified 2026-12-24T02:40]: triggers [["schedule", "justhodl-whales-weekly", "ENABLED", "cron(10 13 ? * MON *)"]] | cadence rows 0 | per day I/E: 12-21 1/0, 12-24 5/0
## B. controls (dailies known to run)

- `11:28:01` CONTROL unemployment [arm64, modified 2026-12-25T04:33]: triggers [["schedule", "justhodl-unemployment-daily", "ENABLED", "cron(40 16 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 2/0, 12-23 1/0, 12-24 1/0
- `11:28:01` CONTROL gdelt-sentiment [x86_64, modified 2026-12-24T02:08]: triggers [["rule", "justhodl-gdelt-sentiment-30min", "ENABLED", "cron(43 3 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 2/0, 12-25 1/0
- `11:28:02` CONTROL history-snapshotter [x86_64, modified 2026-12-24T02:10]: triggers [["rule", "justhodl-history-snapshotter-daily", "ENABLED", "cron(5 13 * * ? *)"]] | cadence rows 0 | per day I/E: 12-18 1/0, 12-19 1/0, 12-20 1/0, 12-21 1/0, 12-22 1/0, 12-23 1/0, 12-24 2/0
## C. reading

- `11:28:02` daily_trigger_on_but_silent (0): -
- `11:28:02` no_trigger (0): -
- `11:28:02` trigger_disabled (9): accum-composite (justhodl-accum-composite-daily DISABLED; justhodl-accum-composite-daily DISABLED); bloomberg-v8 (justhodl-bloomberg-v8-hourly DISABLED); chart-vision (chart-vision-daily DISABLED); distribution-composite (justhodl-distribution-composite-daily DISABLED; justhodl-distribution-composite-daily DISABLED); forced-selling-bounce (justhodl-forced-selling-bounce-sched DISABLED; justhodl-forced-selling-bounce-30min DISABLED); powell-pivot (justhodl-powell-pivot-4h DISABLED); smart-wake (justhodl-smart-wake-hourly DISABLED); stealth-flow (justhodl-stealth-flow-daily DISABLED); theme-cascade-backtest (justhodl-theme-cascade-backtest-daily DISABLED)
- `11:28:02` weekly_or_monthly (11): alpha-calibrator (cron(0 9 ? * SUN *)); bagger-engine (cron(0 12 ? * SUN *)); brain-compiler (cron(0 6 1 * ? *)); fi-census (cron(0 7 2,16 * ? *)); fundamental-census (cron(0 6 1,15 * ? *)); inventory-drawdown (cron(30 23 ? * TUE *)); nyfed-dealer-survey (rate(7 days)); sellside-views (cron(4 14 ? * MON,WED,FRI *)); signal-halflife (cron(0 6 ? * MON *)); spx-beaters (cron(36 14 ? * SAT *)); whales (cron(10 13 ? * MON *))
- `11:28:02` errors (0): -

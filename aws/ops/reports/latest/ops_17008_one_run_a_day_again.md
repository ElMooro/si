# ops 17008 - one run a day again

**Status:** failure  
**Duration:** 0.8s  
**Finished:** 2026-12-24T03:58:59+00:00  

## Data

| engines | problems |
|---|---|
| 6 | 1 |

## Log
- `03:58:58` ✗ justhodl-dealer-gex left as it is: {"targets": 1, "same": true, "stays": "DISABLED", "record": "DISABLED", "input": false}
- `03:58:58` ✅ justhodl-options-flow: justhodl-options-flow-30m ENABLED -> DISABLED, keeps justhodl-options-flow-30m (cron(33 15 * * ? *))
- `03:58:58` ✅ justhodl-short-interest: justhodl-short-interest-6h ENABLED -> DISABLED, keeps justhodl-short-interest-schedule (cron(15 7 ? * * *))
- `03:58:58` ✅ justhodl-vix-backwardation-trigger: justhodl-vix-backwardation-trigger-daily ENABLED -> DISABLED, keeps justhodl-vix-backwardation-daily (cron(15 13 * * ? *))
- `03:58:59` ✅ justhodl-vol-surface: justhodl-vol-surface-sched ENABLED -> DISABLED, keeps justhodl-vol-surface-daily (cron(30 13 * * ? *))
- `03:58:59` ✅ justhodl-opex-calendar: justhodl-opex-calendar-sched ENABLED -> DISABLED, keeps justhodl-opex-calendar-daily (cron(1 11 * * ? *))

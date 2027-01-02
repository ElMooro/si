# 7234 - switch off the old Share Flows publisher (DRY RUN: nothing is changed)

**Status:** success  
**Duration:** 15.6s  
**Finished:** 2026-12-03T20:14:24+00:00  

## Data

| dry_run | engines | triggers |
|---|---|---|
| True | 1 | 1 |

## Log
- `20:14:09` justhodl-share-flows: Rebuilt as justhodl-share-flows-desk on the SEC filings the warehouse keeps (the owner's word: "rebuild share flows"). This publisher can publish only what the capital-structure source refresh hands it, and that sweep (11,305 FMP requests) has been latched failed since 2026-10-08 and is now switched off; the function has failed every run since
## 1. every live trigger of the function

- `20:14:17` bus default: 588 scheduled rules
- `20:14:17` bus justhodl-system-events: 0 scheduled rules
- `20:14:23` scheduler: 480 schedules in 1 group(s)
- `20:14:23`   justhodl-share-flows <- sched justhodl-share-flows-daily [ENABLED] cron(35 13 * * ? *) : to be switched off
- `20:14:23` ✅ every ENABLED trigger of the function is in the plan
- `20:14:23` ✅ every planned trigger exists live (1 planned)
- `20:14:23` ✅ no planned trigger also starts another engine
- `20:14:23` ✅ the function is not started by a fan-out tick {}
## 2. the triggers

- `20:14:23` retime: 0 items
- `20:14:23` disable: 1 items
- `20:14:23`   sched justhodl-share-flows-daily: would_apply 
- `20:14:23` ✅ triggers: {"would_apply": 1}
## 3. the schedule manifest the reconciler enforces (in the bucket)

- `20:14:24` entries that change state in the bucket's copy: 1 of 1 planned | the bucket's copy differs elsewhere from the repository's
- `20:14:24` ✅ after the edit every planned trigger reads DISABLED in the manifest
- `20:14:24` reconciler mode: enforce-duplicates
- `20:14:24` ✅ dry run clean: 1 triggers would be switched off

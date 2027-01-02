# 7235 - switch off the old Share Flows publisher (APPLY)

**Status:** success  
**Duration:** 35.5s  
**Finished:** 2026-12-03T20:16:30+00:00  

## Data

| dry_run | engines | triggers |
|---|---|---|
| False | 1 | 1 |

## Log
- `20:15:54` justhodl-share-flows: Rebuilt as justhodl-share-flows-desk on the SEC filings the warehouse keeps (the owner's word: "rebuild share flows"). This publisher can publish only what the capital-structure source refresh hands it, and that sweep (11,305 FMP requests) has been latched failed since 2026-10-08 and is now switched off; the function has failed every run since
## 1. every live trigger of the function

- `20:16:02` bus default: 588 scheduled rules
- `20:16:02` bus justhodl-system-events: 0 scheduled rules
- `20:16:03` scheduler: 480 schedules in 1 group(s)
- `20:16:03`   justhodl-share-flows <- sched justhodl-share-flows-daily [ENABLED] cron(35 13 * * ? *) : to be switched off
- `20:16:03` ✅ every ENABLED trigger of the function is in the plan
- `20:16:03` ✅ every planned trigger exists live (1 planned)
- `20:16:03` ✅ no planned trigger also starts another engine
- `20:16:03` ✅ the function is not started by a fan-out tick {}
## 2. the triggers

- `20:16:03` retime: 0 items
- `20:16:03` disable: 0 items
- `20:16:03`   sched justhodl-share-flows-daily: applied 
- `20:16:03` ✅ triggers: {"applied": 1}
## 3. the schedule manifest the reconciler enforces (in the bucket)

- `20:16:03` entries that change state in the bucket's copy: 1 of 1 planned | the bucket's copy differs elsewhere from the repository's
- `20:16:03` ✅ after the edit every planned trigger reads DISABLED in the manifest
- `20:16:03` reconciler mode: enforce-duplicates
- `20:16:03` ✅ the bucket's manifest carries the schedule as DISABLED (previous copy backed up under backups/retire-share-flows-2026-12-03/20261203T201603Z/)
## 4. read back

- `20:16:30` ✅ no trigger of the function is ENABLED
- `20:16:30` way back: set its trigger ENABLED again (definitions backed up under s3://justhodl-ops-private-857687956942/backups/retire-share-flows-2026-12-03/20261203T201603Z/)
- `20:16:30` ✅ the old publisher's schedule is switched off

# 7222 - switch off the two CryptoQuant engines (APPLY)

**Status:** success  
**Duration:** 23.5s  
**Finished:** 2026-12-03T16:42:41+00:00  

## Data

| dry_run | engines | triggers |
|---|---|---|
| False | 2 | 2 |

## Log
- `16:42:17` justhodl-cq-feed: CryptoQuant is no longer used (the owner's word). The feed asks the same account for the full catalog snapshot once a day
- `16:42:17` justhodl-cryptoquant: CryptoQuant is no longer used (the owner's word). Its API answers 402 payment required / credits exhausted on all 54 core measures since 2026-12-02 (403 on 47 since 2026-11-25); the engine failed every run, three attempts a day
## 1. every live trigger of the two

- `16:42:24` bus default: 588 scheduled rules
- `16:42:24` bus justhodl-system-events: 0 scheduled rules
- `16:42:28` scheduler: 478 schedules in 1 group(s)
- `16:42:28`   justhodl-cq-feed <- sched cq-feed-daily [ENABLED] cron(50 10 * * ? *) : to be switched off
- `16:42:28`   justhodl-cryptoquant <- rule justhodl-cryptoquant-daily [ENABLED] cron(5 21 * * ? *) : to be switched off
- `16:42:28` ✅ every ENABLED trigger of the two is in the plan
- `16:42:28` ✅ every planned trigger exists live (2 planned)
- `16:42:28` ✅ no planned trigger also starts another engine
- `16:42:28` ✅ neither of the two is started by a fan-out tick {}
## 2. the triggers

- `16:42:28` retime: 0 items
- `16:42:29` disable: 1 items
- `16:42:29`   sched cq-feed-daily: applied 
- `16:42:29`   rule justhodl-cryptoquant-daily: applied 
- `16:42:29` ✅ triggers: {"applied": 2}
## 3. the schedule manifest the reconciler enforces (in the bucket)

- `16:42:29` entries that change state in the bucket's copy: 2 of 2 planned | the bucket's copy differs elsewhere from the repository's
- `16:42:29` ✅ after the edit every planned trigger reads DISABLED in the manifest
- `16:42:29` reconciler mode: enforce-duplicates
- `16:42:30` ✅ the bucket's manifest carries the two as DISABLED (previous copy backed up under backups/retire-cryptoquant-2026-12-03/20261203T164228Z/)
## 4. read back

- `16:42:41` ✅ no trigger of the two is ENABLED
- `16:42:41` way back for one engine: set its trigger ENABLED again (definitions backed up under s3://justhodl-ops-private-857687956942/backups/retire-cryptoquant-2026-12-03/20261203T164228Z/)
- `16:42:41` ✅ the two are switched off

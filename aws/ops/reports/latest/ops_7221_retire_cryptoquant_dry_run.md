# 7221 - switch off the two CryptoQuant engines (DRY RUN: nothing is changed)

**Status:** success  
**Duration:** 16.6s  
**Finished:** 2026-12-03T16:41:26+00:00  

## Data

| dry_run | engines | triggers |
|---|---|---|
| True | 2 | 2 |

## Log
- `16:41:09` justhodl-cq-feed: CryptoQuant is no longer used (the owner's word). The feed asks the same account for the full catalog snapshot once a day
- `16:41:09` justhodl-cryptoquant: CryptoQuant is no longer used (the owner's word). Its API answers 402 payment required / credits exhausted on all 54 core measures since 2026-12-02 (403 on 47 since 2026-11-25); the engine failed every run, three attempts a day
## 1. every live trigger of the two

- `16:41:18` bus default: 588 scheduled rules
- `16:41:19` bus justhodl-system-events: 0 scheduled rules
- `16:41:25` scheduler: 478 schedules in 1 group(s)
- `16:41:25`   justhodl-cq-feed <- sched cq-feed-daily [ENABLED] cron(50 10 * * ? *) : to be switched off
- `16:41:25`   justhodl-cryptoquant <- rule justhodl-cryptoquant-daily [ENABLED] cron(5 21 * * ? *) : to be switched off
- `16:41:25` ✅ every ENABLED trigger of the two is in the plan
- `16:41:25` ✅ every planned trigger exists live (2 planned)
- `16:41:25` ✅ no planned trigger also starts another engine
- `16:41:25` ✅ neither of the two is started by a fan-out tick {}
## 2. the triggers

- `16:41:25` retime: 0 items
- `16:41:25` disable: 2 items
- `16:41:25`   sched cq-feed-daily: would_apply 
- `16:41:25`   rule justhodl-cryptoquant-daily: would_apply 
- `16:41:25` ✅ triggers: {"would_apply": 2}
## 3. the schedule manifest the reconciler enforces (in the bucket)

- `16:41:26` entries that change state in the bucket's copy: 2 of 2 planned | the bucket's copy differs elsewhere from the repository's
- `16:41:26` ✅ after the edit every planned trigger reads DISABLED in the manifest
- `16:41:26` reconciler mode: enforce-duplicates
- `16:41:26` ✅ dry run clean: 2 triggers would be switched off

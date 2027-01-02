# 7209 - switch off seven duplicate engines (APPLY)

**Status:** success  
**Duration:** 37.4s  
**Finished:** 2026-12-03T15:18:49+00:00  

## Data

| dry_run | engines | triggers |
|---|---|---|
| False | 7 | 7 |

## Log
- `15:18:11` justhodl-catalyst-clusters: duplicate: justhodl-catalyst-calendar and justhodl-catalyst-chain are live; published nothing for 67 days
- `15:18:11` justhodl-causality-scanner: no page or engine reads it; lead-lag discovery is covered by justhodl-leadlag-graph and justhodl-edge-discovery; ran into its time limit every run for 43 days
- `15:18:11` justhodl-crypto-funding: duplicate: justhodl-hyperliquid-perps (funding and open interest) and justhodl-crypto-basis are live; published nothing for 85 days; its source's terms keep the data to personal use
- `15:18:11` justhodl-dark-pool: duplicate: justhodl-dark-pool-weekly (FINRA weekly dark-pool file) and justhodl-finra-short (daily short volume) are live; this engine failed every run for 47 days
- `15:18:11` justhodl-feed-catalog: duplicate: justhodl-feed-registry, justhodl-engine-registry and the freshness report are live; failed every run for 15 days
- `15:18:11` justhodl-positioning-analog: duplicate: justhodl-historical-analogs is live; failed every run for 39 days
- `15:18:11` justhodl-research-backtest: duplicate: justhodl-signal-backtest and justhodl-track-record are live; the research desk no longer issues the ratings it graded; failed every run for 52 days
## 1. every live trigger of the seven

- `15:18:21` bus default: 588 scheduled rules
- `15:18:21` bus justhodl-system-events: 0 scheduled rules
- `15:18:28` scheduler: 478 schedules in 1 group(s)
- `15:18:28`   justhodl-catalyst-clusters <- sched justhodl-catalyst-clusters-daily [ENABLED] cron(15 14 * * ? *) : to be switched off
- `15:18:28`   justhodl-causality-scanner <- rule causality-scanner-daily-resurrected [ENABLED] cron(8 14 * * ? *) : to be switched off
- `15:18:28`   justhodl-causality-scanner <- rule causality-scanner-weekly [DISABLED] cron(0 21 ? * SUN *) : already off
- `15:18:28`   justhodl-causality-scanner <- sched causality-scanner-sched [DISABLED] cron(0 21 ? * SUN *) : already off
- `15:18:28`   justhodl-crypto-funding <- rule justhodl-crypto-funding-hourly [ENABLED] cron(57 4 * * ? *) : to be switched off
- `15:18:28`   justhodl-crypto-funding <- sched crypto-funding-sched [DISABLED] cron(15 4 ? * * *) : already off
- `15:18:28`   justhodl-dark-pool <- rule justhodl-dark-pool-daily [ENABLED] cron(31 23 ? * MON-FRI *) : to be switched off
- `15:18:28`   justhodl-dark-pool <- rule justhodl-dark-pool-weekly [DISABLED] cron(0 14 ? * WED *) : already off
- `15:18:28`   justhodl-feed-catalog <- rule feed-catalog-daily [ENABLED] cron(15 6 * * ? *) : to be switched off
- `15:18:28`   justhodl-feed-catalog <- rule justhodl-feed-catalog-cadence [DISABLED] cron(50 21 * * ? *) : already off
- `15:18:28`   justhodl-positioning-analog <- rule justhodl-positioning-analog-daily [ENABLED] cron(40 22 * * ? *) : to be switched off
- `15:18:28`   justhodl-research-backtest <- rule justhodl-research-backtest-daily [ENABLED] cron(2 11 * * ? *) : to be switched off
- `15:18:28`   justhodl-research-backtest <- rule null [DISABLED] cron(30 7 ? * * *) : already off
- `15:18:28` ✅ every ENABLED trigger of the seven is in the plan
- `15:18:28` ✅ every planned trigger exists live (7 planned)
- `15:18:28` ✅ no planned trigger also starts another engine
- `15:18:28` ✅ none of the seven is started by a fan-out tick {}
## 2. the triggers

- `15:18:29` retime: 0 items
- `15:18:31` disable: 6 items
- `15:18:31`   sched justhodl-catalyst-clusters-daily: applied 
- `15:18:31`   rule causality-scanner-daily-resurrected: applied 
- `15:18:31`   rule justhodl-crypto-funding-hourly: applied 
- `15:18:31`   rule justhodl-dark-pool-daily: applied 
- `15:18:31`   rule feed-catalog-daily: applied 
- `15:18:31`   rule justhodl-positioning-analog-daily: applied 
- `15:18:31`   rule justhodl-research-backtest-daily: applied 
- `15:18:31` ✅ triggers: {"applied": 7}
## 3. the schedule manifest the reconciler enforces (in the bucket)

- `15:18:31` entries that change state in the bucket's copy: 7 of 7 planned | the bucket's copy differs elsewhere from the repository's
- `15:18:31` ✅ after the edit every planned trigger reads DISABLED in the manifest
- `15:18:31` reconciler mode: enforce-duplicates
- `15:18:32` ✅ the bucket's manifest carries the seven as DISABLED (previous copy backed up under backups/retire-2026-12-03/20261203T151828Z/)
## 4. read back

- `15:18:49` ✅ no trigger of the seven is ENABLED
- `15:18:49` way back for one engine: set its trigger ENABLED again (definitions backed up under s3://justhodl-ops-private-857687956942/backups/retire-2026-12-03/20261203T151828Z/)
- `15:18:49` ✅ the seven are switched off

# ops 7546 - engines behind his favourites: schedules, runs, last errors (read only)

**Status:** success  
**Duration:** 31.0s  
**Finished:** 2026-12-12T03:41:55+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## justhodl-ofr-stfm

- `03:41:25` modified 2026-12-06T18:38:19.000+0000, timeout 600, memory 1024
- `03:41:25` reserved concurrency 2
- `03:41:25` rule justhodl-ofr-stfm-hourly cron(3 2 * * ? *) DISABLED
- `03:41:25` invocations by day: 11-21:3 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:2 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:25` errors by day: 
- `03:41:26` last log event 2026-12-12T02:29:38.519000+00:00
## justhodl-treasury-noise

- `03:41:26` modified 2026-09-09T01:58:04.000+0000, timeout 180, memory 512
- `03:41:26` reserved concurrency None
- `03:41:27` rule justhodl-treasury-noise-daily cron(30 13 ? * TUE-SAT *) ENABLED
- `03:41:27` invocations by day: 11-21:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:27` errors by day: 
- `03:41:27` last log event 2026-12-11T13:30:22.695000+00:00
- `03:41:28`   [treasury-noise] FRED DGS2 fail: HTTP Error 500: Internal Server Error
## justhodl-forward-returns

- `03:41:28` modified 2026-12-07T21:36:30.000+0000, timeout 300, memory 1024
- `03:41:28` reserved concurrency None
- `03:41:28` rule forward-returns-weekly cron(0 3 ? * SUN *) ENABLED
- `03:41:29` invocations by day: 11-21:1 11-28:1 12-05:1
- `03:41:29` errors by day: 
- `03:41:29` last log event 2026-12-06T03:00:32.917000+00:00
## justhodl-edge-discovery

- `03:41:29` modified 2026-12-11T14:12:50.000+0000, timeout 600, memory 1024
- `03:41:29` reserved concurrency None
- `03:41:29` rule justhodl-edge-discovery-weekly cron(3 11 ? * SUN *) ENABLED
- `03:41:30` invocations by day: 11-22:1 11-29:1 12-06:1
- `03:41:30` errors by day: 
- `03:41:30` last log event 2026-12-06T11:03:18.105000+00:00
## justhodl-whales

- `03:41:31` modified 2026-12-07T22:36:25.000+0000, timeout 600, memory 1024
- `03:41:31` reserved concurrency None
- `03:41:31` NO SCHEDULE RULE targets it
- `03:41:31` invocations by day: 11-23:1 11-30:1 12-07:1
- `03:41:31` errors by day: 
- `03:41:31` last log event 2026-12-07T13:10:31.084000+00:00
## justhodl-playbook-engine

- `03:41:32` modified 2026-12-11T14:29:41.000+0000, timeout 300, memory 1024
- `03:41:32` reserved concurrency 2
- `03:41:32` NO SCHEDULE RULE targets it
- `03:41:32` invocations by day: 11-23:1 11-30:1 12-07:1
- `03:41:32` errors by day: 
- `03:41:32` last log event 2026-12-07T07:00:18.123000+00:00
## justhodl-fundamental-census

- `03:41:33` modified 2026-11-03T05:52:13.000+0000, timeout 900, memory 1536
- `03:41:33` reserved concurrency None
- `03:41:33` NO SCHEDULE RULE targets it
- `03:41:33` invocations by day: 12-01:4
- `03:41:33` errors by day: 
- `03:41:33` last log event 2026-12-01T06:41:48.663000+00:00
## justhodl-bagger-engine

- `03:41:34` modified 2026-12-07T21:01:47.000+0000, timeout 720, memory 1024
- `03:41:34` reserved concurrency None
- `03:41:34` rule bagger-engine-weekly cron(0 12 ? * SUN *) ENABLED
- `03:41:35` invocations by day: 11-21:1 11-22:1 11-29:1 12-06:1
- `03:41:35` errors by day: 
- `03:41:35` last log event 2026-12-06T12:06:11.529000+00:00
- `03:41:35`   [tg] err: HTTP Error 401: Unauthorized
## justhodl-hiring-velocity

- `03:41:36` modified 2026-12-07T21:41:04.000+0000, timeout 600, memory 1024
- `03:41:36` reserved concurrency None
- `03:41:36` rule hiring-velocity-weekly cron(30 12 ? * SUN *) ENABLED
- `03:41:36` invocations by day: 11-21:1 11-22:1 11-29:1 12-06:1
- `03:41:36` errors by day: 
- `03:41:36` last log event 2026-12-06T12:32:15.887000+00:00
## justhodl-inventory-drawdown

- `03:41:37` modified 2026-12-07T21:46:16.000+0000, timeout 180, memory 512
- `03:41:37` reserved concurrency None
- `03:41:37` rule justhodl-inventory-drawdown-weekly cron(30 23 ? * TUE *) ENABLED
- `03:41:38` invocations by day: 11-24:1 12-01:1 12-08:1
- `03:41:38` errors by day: 
- `03:41:38` last log event 2026-12-08T23:30:42.249000+00:00
## justhodl-tv-notes-ingest

- `03:41:39` modified 2026-09-26T17:23:01.000+0000, timeout 300, memory 1024
- `03:41:39` reserved concurrency 2
- `03:41:39` NO SCHEDULE RULE targets it
- `03:41:39` invocations by day: 
- `03:41:39` errors by day: 
- `03:41:39` last log event 2026-08-24T19:41:02.972000+00:00
## justhodl-estimate-revisions

- `03:41:39` modified 2026-12-11T16:43:28.000+0000, timeout 120, memory 512
- `03:41:39` reserved concurrency None
- `03:41:40` rule estrev-daily-am cron(40 13 ? * MON-FRI *) DISABLED
- `03:41:40` rule estrev-daily-pm cron(40 17 ? * MON-FRI *) DISABLED
- `03:41:40` rule justhodl-estimate-revisions-daily cron(1 12 * * ? *) ENABLED
- `03:41:40` invocations by day: 11-21:6 11-22:6 11-23:6 11-24:6 11-25:6 11-26:6 11-27:6 11-28:6 11-29:6 11-30:6 12-01:6 12-02:6 12-03:6 12-04:6 12-05:6 12-06:6 12-07:6 12-08:6 12-09:6 12-10:6 12-11:8
- `03:41:40` errors by day: 11-21:6 11-22:6 11-23:6 11-24:6 11-25:6 11-26:6 11-27:6 11-28:6 11-29:6 11-30:6 12-01:6 12-02:6 12-03:6 12-04:6 12-05:6 12-06:6 12-07:6 12-08:6 12-09:6 12-10:6 12-11:6
- `03:41:40` last log event 2026-12-11T16:46:44.731000+00:00
- `03:41:41`   [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acq
## justhodl-sector-rotation

- `03:41:41` modified 2026-12-11T18:57:15.000+0000, timeout 300, memory 1024
- `03:41:41` reserved concurrency None
- `03:41:41` rule justhodl-sector-rotation-6h cron(12 18 * * ? *) DISABLED
- `03:41:42` rule justhodl-sector-rotation-hourly cron(38 18 * * ? *) ENABLED
- `03:41:42` rule justhodl-sector-rotation-sched cron(5 21 ? * MON-FRI *) DISABLED
- `03:41:42` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:2 12-09:2 12-10:4 12-11:6
- `03:41:42` errors by day: 12-08:1 12-09:1 12-10:2 12-11:3
- `03:41:42` last log event 2026-12-11T19:01:59.265000+00:00
## justhodl-sector-tilt

- `03:41:43` modified 2026-12-11T18:57:44.000+0000, timeout 300, memory 1024
- `03:41:43` reserved concurrency None
- `03:41:43` NO SCHEDULE RULE targets it
- `03:41:44` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:3 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:3
- `03:41:44` errors by day: 12-03:1 12-11:1
- `03:41:44` last log event 2026-12-11T19:02:13.423000+00:00
## justhodl-credit-before-equity

- `03:41:44` modified 2026-12-11T15:38:50.000+0000, timeout 900, memory 3008
- `03:41:44` reserved concurrency None
- `03:41:45` rule justhodl-credit-before-equity-daily cron(35 22 * * ? *) ENABLED
- `03:41:45` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:5 11-25:3 11-26:5 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:3 12-09:1 12-10:1 12-11:1
- `03:41:45` errors by day: 12-08:3
- `03:41:45` last log event 2026-12-11T22:36:07.615000+00:00
## justhodl-market-extremes

- `03:41:46` modified 2026-09-29T21:17:43.000+0000, timeout 60, memory 256
- `03:41:46` reserved concurrency None
- `03:41:46` NO SCHEDULE RULE targets it
- `03:41:46` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:46` errors by day: 
- `03:41:46` last log event 2026-12-11T23:11:59.977000+00:00
## justhodl-capital-flow

- `03:41:47` modified 2026-12-07T21:08:33.000+0000, timeout 300, memory 1024
- `03:41:47` reserved concurrency None
- `03:41:47` rule justhodl-capital-flow-daily cron(30 16 * * ? *) ENABLED
- `03:41:48` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:48` errors by day: 
- `03:41:48` last log event 2026-12-11T16:31:27.134000+00:00
## justhodl-political-stocks

- `03:41:49` modified 2026-11-03T05:59:55.000+0000, timeout 300, memory 512
- `03:41:49` reserved concurrency None
- `03:41:49` rule political-stocks-daily cron(0 14 * * ? *) ENABLED
- `03:41:49` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:49` errors by day: 
- `03:41:49` last log event 2026-12-11T14:00:24.627000+00:00
## justhodl-liquidity-inflection

- `03:41:50` modified 2026-09-19T06:44:28.000+0000, timeout 600, memory 1536
- `03:41:50` reserved concurrency 2
- `03:41:50` rule justhodl-liquidity-inflection-daily cron(8 12 * * ? *) ENABLED
- `03:41:51` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:51` errors by day: 
- `03:41:51` last log event 2026-12-11T12:10:09.993000+00:00
## bls-labor-agent

- `03:41:52` modified 2026-07-12T02:39:22.000+0000, timeout 180, memory 512
- `03:41:53` reserved concurrency 2
- `03:41:53` rule bls-labor-agent-daily cron(0 14 * * ? *) ENABLED
- `03:41:53` invocations by day: 11-21:8 11-22:8 11-23:5 11-24:6 11-25:7 11-26:7 11-27:6 11-28:7 11-29:25 11-30:35 12-01:22 12-02:5 12-03:6 12-04:6 12-05:6 12-06:5 12-07:25 12-08:5 12-09:10 12-10:10 12-11:6
- `03:41:53` errors by day: 11-21:2 12-10:1
- `03:41:53` last log event 2026-12-11T22:21:18.259000+00:00
## justhodl-momentum-scanner

- `03:41:54` modified 2026-12-11T14:25:00.000+0000, timeout 600, memory 2048
- `03:41:54` reserved concurrency None
- `03:41:54` NO SCHEDULE RULE targets it
- `03:41:54` invocations by day: 11-21:1 11-22:1 11-23:1 11-24:1 11-25:1 11-26:1 11-27:1 11-28:1 11-29:1 11-30:1 12-01:1 12-02:1 12-03:1 12-04:1 12-05:1 12-06:1 12-07:1 12-08:1 12-09:1 12-10:1 12-11:1
- `03:41:54` errors by day: 
- `03:41:54` last log event 2026-12-11T11:00:51.708000+00:00

# ops 7202 - the engine directory as the monitor's source of schedules (read-only)

**Status:** success  
**Duration:** 2.5s  
**Finished:** 2026-12-03T13:32:23+00:00  

## Data

| directory_age_h | events_listrules | events_listtargetsbyrule | every_expression_known | none_known | scheduler_getschedule | scheduler_listschedulegroups | scheduler_listschedules |
|---|---|---|---|---|---|---|---|
| 7.9 |  |  | 447 | 351 |  |  |  |
|  | allowed | allowed |  |  | allowed | implicitDeny | allowed |

## Log
## A. the engine directory

- `13:32:21` written 2026-12-03T05:40:55 (7.9 h ago), 600,996 B, encoding None, version 1.0.0, generated_at 2026-12-03T05:40:54, engines 943, scheduled 804
- `13:32:21` engines with an enabled schedule: every expression known 447, some known 6, none known 351
- `13:32:21` entries: {"no enabled schedule": 139, "events with expression": 479, "scheduler without expression": 390}
- `13:32:21` engines with a list of documents they write (outs): 822; documents named in all: 1461
- `13:32:21` fields of one record: ["doc", "last_modified", "memory_mb", "outs", "package_type", "reads", "runtime", "scheduled", "schedules", "timeout_s"]
## B. may the common role read a Scheduler entry's expression

- `13:32:22`   scheduler:GetSchedule: allowed
- `13:32:22`   scheduler:ListSchedules: allowed
- `13:32:22`   scheduler:ListScheduleGroups: implicitDeny
- `13:32:22`   events:ListRules: allowed
- `13:32:22`   events:ListTargetsByRule: allowed
- `13:32:22`   justhodl-engine-registry: last log 12-03 05:40; run 22.1 s, 104 MB; 'AccessDenied' 0x, 'not authorized' 0x, 'get_schedule'/'GetSchedule' 0x
- `13:32:23`   justhodl-fleet-integrity: last log 12-03 05:01; run 73.5 s, 107 MB; 'AccessDenied' 0x, 'not authorized' 0x, 'get_schedule'/'GetSchedule' 0x
- `13:32:23`   justhodl-feed-heartbeat: last log 12-03 01:15; run 7.9 s, 104 MB; 'AccessDenied' 0x, 'not authorized' 0x, 'get_schedule'/'GetSchedule' 0x
## C. the monitor's own last run

- `13:32:23`   run 116.4 s of 300 s, 136 MB of 512 MB
- `13:32:23`   [freshness-monitor] v3.0.0 run_id=20261203_075722
- `13:32:23`   [freshness-monitor] 1 rule(s) in manifest
- `13:32:23`   [freshness-monitor] enumerated=1243 truncated=False
- `13:32:23`   [freshness-monitor] tracked=1583  stale=0  fresh=935  invalid/empty=5  source_stale=300  missing=34
- `13:32:23`   [telegram] DELIVERY_FAILED
- `13:32:23`   [telegram] DELIVERY_FAILED
- `13:32:23`   [freshness-monitor] done tracked=1583 mode=normal
- `13:32:23` ✅ read complete

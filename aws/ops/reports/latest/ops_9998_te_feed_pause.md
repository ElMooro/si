# ops 9998 - pause the Trading Economics feed

**Status:** success  
**Duration:** 2.3s  
**Finished:** 2026-12-23T19:31:38+00:00  

## Data

| already_disabled | expr | fanout_ticks | freshness_limit_before | freshness_limit_now | group | schedule | state | te_file_bytes | te_file_unchanged | te_file_written | triggers_found |
|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  | 878866 |  | 2026-12-21T02:29:47+00:00 |  |
|  | rate(24 hours) |  |  |  | default | te-feed-daily | ENABLED |  |  |  |  |
| False |  | [] |  |  |  |  |  |  |  |  |  |
|  |  |  | null | 8760.0 |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  | True |  | 1 |

## Log
## EventBridge rules

## EventBridge Scheduler

- `19:31:37` ✅ schedule te-feed-daily disabled (kept, not deleted)
## Fan-out list

## Freshness limit

## Check

## How to switch it back on

- `19:31:38` aws scheduler update-schedule ... --name te-feed-daily --state ENABLED (same settings)
- `19:31:38` set key_overrides["data/te-feed.json"] back to null in data/_freshness-manifest.json

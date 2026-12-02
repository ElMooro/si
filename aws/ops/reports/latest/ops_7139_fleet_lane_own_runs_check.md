# 7139 - the fleet lane's importers running by themselves, 2026-12-02T22:45+00:00 (read-only)

**Status:** success  
**Duration:** 115.7s  
**Finished:** 2026-12-02T22:47:32+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | stood_in |
|---|---|---|---|---|---|---|
| 0 | 0 | 119 | 119 | 0 | 29 | 1 |

## Log
## 1. the code they carry

- `22:46:30` ✅ 119 of 119 importers carry code changed after the push of 2026-12-02 21:31 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `22:47:31` 29 of 119 importers have run since the deploy
- `22:47:31` ✅ no failure names the shim or the stand-in: []
- `22:47:31` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `22:47:31` engines that failed the day before the deploy: 0; failing since: 0
## 3. where the stand-in spoke

- `22:47:31`    cftc-futures-positioning-agent: 1 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `22:47:31` 1 engines were answered by the warehouse after a refusal from Massive
## 4. the switch

- `22:47:32` no switch object (NoSuchKey): the fleet runs in auto - Massive first, the warehouse on a refusal
- `22:47:32` ✅ read

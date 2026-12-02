# 7139 - the fleet lane's importers running by themselves, 2026-12-02T13:21+00:00 (read-only)

**Status:** success  
**Duration:** 104.7s  
**Finished:** 2026-12-02T13:23:36+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | stood_in |
|---|---|---|---|---|---|---|
| 0 | 0 | 119 | 119 | 0 | 38 | 2 |

## Log
## 1. the code they carry

- `13:22:35` ✅ 119 of 119 importers carry code changed after the push of 2026-12-02 03:38 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `13:23:36` 38 of 119 importers have run since the deploy
- `13:23:36` ✅ no failure names the shim or the stand-in: []
- `13:23:36` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `13:23:36` engines that failed the day before the deploy: 0; failing since: 0
## 3. where the stand-in spoke

- `13:23:36`    cftc-futures-positioning-agent: 1 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `13:23:36`    justhodl-price-redundancy: 1 line(s) - [massive-standin] Massive refused (HTTP 403): answering from the warehouse
- `13:23:36` 2 engines were answered by the warehouse after a refusal from Massive
## 4. the switch

- `13:23:36` no switch object (NoSuchKey): the fleet runs in auto - Massive first, the warehouse on a refusal
- `13:23:36` ✅ read

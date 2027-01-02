# ops 7236 - the portfolio snapshot's storage guard: which lifecycle rule it refuses on (read only)

**Status:** failure  
**Duration:** 14.1s  
**Finished:** 2026-12-03T22:09:22+00:00  

## Data

| current_document | refusals_in_window | rules | rules_that_trip_the_guard |
|---|---|---|---|
| 2026-10-16 | 56 | 11 | 1 |

## Log
## A. the bucket's lifecycle rules, with the guard's own test

- `22:09:08` 11 rules; the guard looks only at enabled rules that expire objects (current or noncurrent)
- `22:09:08`   <long token>                                         Enabled  prefix 'archive/'                                   unfinished uploads; storage class moves | not looked at (expires no object)
- `22:09:08`   <long token>                                         Enabled  prefix ''                                           unfinished uploads | not looked at (expires no object)
- `22:09:08`   <long token>                                         Enabled  prefix 'screener/snapshots/'                        current after 30 d | apart
- `22:09:08`   jh-noncurrent-14d                                    Enabled  prefix ''                                           unfinished uploads | not looked at (expires no object)
- `22:09:08`   justhodl-e9-warm-ia                                  Enabled  prefix 'data/warm/'                                 storage class moves | not looked at (expires no object)
- `22:09:08`   justhodl-e9-raw-glacier-ir                           Enabled  prefix 'data/raw/'                                  storage class moves | not looked at (expires no object)
- `22:09:08`   justhodl-e9-attic-ia                                 Enabled  prefix 'data/attic/'                                storage class moves | not looked at (expires no object)
- `22:09:08`   <long token>                                         Enabled  prefix 'data/providers/'                            expired delete markers; unfinished uploads | apart
- `22:09:08`   <long token>                                         Enabled  prefix 'data/'                                      expired delete markers | apart
- `22:09:08`   <long token>                                         Enabled  prefix 'system-events/'                             expired delete markers | apart
- `22:09:08` ✗ <long token>                                         Enabled  prefix ''                                           noncurrent after 1 d, newest 10 kept | CONFLICT: the whole bucket
- `22:09:08` ✗ 1 rule(s) trip the guard: <long token>
## B. the snapshot's own objects (dates and counts only)

- `22:09:08` current document: written 2026-10-16T22:40:49 (47 days ago)
- `22:09:08` kept versions of the document: 11 (oldest 2026-10-16, newest 2026-10-16), delete markers 0
- `22:09:09` history folder: 720 objects (oldest 2026-09-30, newest 2026-10-16)
## C. the engine's runs, last 45 days (counts and the guard's fixed labels only)

- `22:09:22` days with a run: 14 of the last 45; runs 56; refusals 56
- `22:09:22` days with a run and no refusal: 0
- `22:09:22`     56 x Snapshot retention conflicts with lifecycle expiry (first 2026-11-20, last 2026-12-03 in this window)
- `22:09:22`   2026-11-27: 4 runs, 4 refusals
- `22:09:22`   2026-11-28: 4 runs, 4 refusals
- `22:09:22`   2026-11-29: 4 runs, 4 refusals
- `22:09:22`   2026-11-30: 4 runs, 4 refusals
- `22:09:22`   2026-12-01: 4 runs, 4 refusals
- `22:09:22`   2026-12-02: 4 runs, 4 refusals
- `22:09:22`   2026-12-03: 4 runs, 4 refusals
- `22:09:22` ⚠ the snapshot stays refused until these rules no longer reach its key or history folder: <long token>

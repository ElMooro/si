# ops 17106 - the storage fuse holds the engine that wrote the files

**Status:** failure  
**Duration:** 666.2s  
**Finished:** 2026-12-24T03:45:35+00:00  

## Error

```
SystemExit: 1
```

## Data

| ok | version |
|---|---|
| False | 1.7.0 |

## Log
## A. the answer on two known days, read from the runner

- `03:35:58` 2026-12-22: ok=True ; 731,381 log files, 3000 read in 89.2 s; about 284,652 files added, 16.79 GB
- `03:35:59`     justhodl-search-library                  engine    141,768 files added of   141,768 writes,     3.5 GB,  50%: hold
- `03:35:59`     github-actions-justhodl                  user       20,447 files added of    30,670 writes,     1.1 GB,   7%: below 20%
- `03:35:59`     justhodl-dark-pool-weekly                engine     15,268 files added of    15,268 writes,     0.1 GB,   5%: below 20%
- `03:35:59`     justhodl-etf-holdings                    engine      9,803 files added of     9,803 writes,     0.2 GB,   3%: below 20%
- `03:35:59`     justhodl-polygon-fx-regime               engine      9,766 files added of     9,766 writes,     0.3 GB,   3%: below 20%
- `03:35:59`     justhodl-etf-universe                    engine      9,429 files added of    18,858 writes,     0.1 GB,   3%: below 20%
- `03:35:59`   would hold: ['justhodl-search-library']
- `03:37:23` 2026-12-23: ok=True ; 686,689 log files, 3000 read in 84.3 s; about 351,995 files added, 12.13 GB
- `03:37:24`     justhodl-search-library                  engine    218,719 files added of   218,719 writes,     4.1 GB,  62%: hold
- `03:37:24`     github-actions-justhodl                  user       20,932 files added of    33,491 writes,     1.6 GB,   6%: below 20%
- `03:37:24`     justhodl-etf-holdings                    engine     11,077 files added of    17,724 writes,     0.1 GB,   3%: below 20%
- `03:37:24`     justhodl-etf-universe                    engine      9,047 files added of    18,093 writes,     0.1 GB,   3%: below 20%
- `03:37:24`     justhodl-smart-money-footprints          engine      6,853 files added of     6,853 writes,     0.0 GB,   2%: below 20%
- `03:37:24`     justhodl-institutions                    engine      6,405 files added of     6,405 writes,     0.1 GB,   2%: below 20%
- `03:37:24`   would hold: ['justhodl-search-library']
## B. the governor's sight of the log (read-only)

- `03:37:24` ✅ policy: 17 statements before, 19 now; the old one is saved
## C. the code

- `03:37:43` governor 1.7.0, stage NORMAL
- `03:37:43` storage_selftest ok=True, access log: readable, scenarios {"quiet": null, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"}
## D. the same two days, asked of the governor itself (holds nothing)

- `03:41:39` 2026-12-22: how=cost, would hold ['justhodl-symdir']; the old rule: ['justhodl-symdir', 'justhodl-finra-full', 'justhodl-polygon-bank']; read null; note the day's log list was not read in time (16 of 16 parts missing); ion: 235330.66 ms	Billed Duration: 235331 ms	Memory Size: 512 MB	Max Memory Used: 183 MB	
- `03:45:35` 2026-12-23: how=cost, would hold ['justhodl-symdir']; the old rule: ['justhodl-symdir', 'justhodl-national-stats', 'justhodl-search-library']; read null; note the day's log list was not read in time (16 of 16 parts missing); ion: 235966.30 ms	Billed Duration: 235967 ms	Memory Size: 512 MB	Max Memory Used: 185 MB	
- `03:45:35` ledger before null, after null
- `03:45:35` ✗ live but the governor's own answer differs from the runner's

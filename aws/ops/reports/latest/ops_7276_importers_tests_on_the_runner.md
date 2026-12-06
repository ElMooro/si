# ops 7276 - the importers' own tests on the runner, 2026-12-06 22:57 UTC

**Status:** success  
**Duration:** 94.0s  
**Finished:** 2026-12-06T22:59:11+00:00  

## Data

| failed | importers |
|---|---|
| 0 | 129 |

## Log
- `22:58:24` 129 engines carry the stand-in (scripts/shared_dependents.py); python 3.12.16
- `22:59:11` ran: 66 with tests, 63 without; passed 66; FAILED 0; slowest ['sector-rotation 19 s', 'sector-tilt 19 s', 'cycle-clock 18 s', 'portfolio-snapshot 15 s']
- `22:59:11` ✅ every importer's own tests pass on the runner

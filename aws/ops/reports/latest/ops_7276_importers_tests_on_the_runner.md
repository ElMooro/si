# ops 7276 - the importers' own tests on the runner, 2026-12-07 02:22 UTC

**Status:** success  
**Duration:** 374.0s  
**Finished:** 2026-12-07T02:28:50+00:00  

## Data

| failed | importers |
|---|---|
| 0 | 130 |

## Log
- `02:23:15` 130 engines carry the stand-in (scripts/shared_dependents.py); python 3.12.16
- `02:28:50` ran: 67 with tests, 63 without; passed 67; FAILED 0; slowest ['symdir 307 s', 'sector-rotation 14 s', 'sector-tilt 14 s', 'cycle-clock 13 s']
- `02:28:50` ✅ every importer's own tests pass on the runner

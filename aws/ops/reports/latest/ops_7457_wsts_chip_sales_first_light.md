# ops 7457 - the WSTS chip sales bank: deployed, and its first reading (apply once)

**Status:** failure  
**Duration:** 7.2s  
**Finished:** 2026-12-11T20:26:28+00:00  

## Error

```
SystemExit: 1
```

## Data

| hand_runs | status |
|---|---|
| 1 | RED |

## Log
## A. what is deployed

- `20:26:22` justhodl-wsts-chip-sales: code of 2026-12-11T20:23:15; state Active; 512 MB, 300 s; handler lambda_function.lambda_handler
- `20:26:22` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, wsts_book.py)
- `20:26:23` justhodl-ask-desk: code of 2026-12-11T20:22:59; state Active; 512 MB, 180 s; handler lambda_function.lambda_handler
- `20:26:23` ✅ justhodl-ask-desk is the repository's 1.0.4: it leaves the WSTS reading out of what its online question router may read
- `20:26:23` ✅ its schedule justhodl-wsts-chip-sales-daily: cron(10 6 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list

- `20:26:24` ✅ the bucket's engine list is the repository's: 961 engines (previous copy backed up privately under 20261211T202623Z)
## C. the first reading, once

- `20:26:24` before: a stranger gets 403 for the reading; 0 objects under the bank's folder
- `20:26:28` justhodl-wsts-chip-sales ran 4 s; status 200; function error None
- `20:26:28` its answer: {"ok": true, "version": "1.0.0", "month": "2026-10", "requests": 2, "downloaded_workbook": true, "problems": 0, "written": 3, "headline": "World chip sales, October 2026: $182.7bn a month on the three-month average, +149.9% on the year (growing faster). Chip cycle: expanding; the reads split on whether it is speeding up or slowing.", "stage": "growing faster", "chip_cycle": "expanding; the reads split on whether it is speeding up or slowing"}
- `20:26:28` ✗ the bank read WSTS's workbook in one run (2 request(s)): World chip sales, October 2026: $182.7bn a month on the three-month average, +149.9% on the year (growing faster). Chip cycle: expanding; the reads split on whether it is speeding up or slowing.
- `20:26:28` the bank's own schedule (06:10 UTC) asks again tomorrow; nothing else is done here
## Verdict

- `20:26:28` ✗ 1 check(s) failed

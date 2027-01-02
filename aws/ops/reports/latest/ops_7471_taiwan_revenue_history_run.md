# ops 7471 - the Taiwan monthly sales bank keeps its whole history (apply once)

**Status:** success  
**Duration:** 14.9s  
**Finished:** 2026-12-11T21:19:43+00:00  

## Data

| months | problems |
|---|---|
| 155 | 0 |

## Log
## A. what is deployed

- `21:19:29` justhodl-taiwan-revenue: code of 2026-12-11T21:12:01; state Active
- `21:19:29` ✅ the deployed code is the repository's, byte for byte
## B. one run by hand

- `21:19:43` run: {"ok": true, "version": "1.1.0", "month": "2026-11", "in_progress": null, "months_changed_count": 0, "document_changed": true, "objects_written": 2, "errors": []}
- `21:19:43` ✅ the bank ran as 1.1.0
- `21:19:43` document: version 1.1.0, made 2026-12-11T21:19:30, month 2026-11; history 155 months from 2014-01; groups ['chain', 'computers', 'market', 'semiconductors']
- `21:19:43` ✅ the reading carries the whole history: 155 months, four groups
- `21:19:43` ✅ the history's last month agrees with the document's own figure: market on the year 50.36 against 50.36
- `21:19:43`    market, last 6 months on the year: [45.14, 45.19, 50.75, 43.78, 47.78, 50.36]; 3-month: [38.33, 42.38, 47.73, 46.7, 47.33, 49.13]
- `21:19:43` ✅ the Taiwan reading now holds every month since 2014-01

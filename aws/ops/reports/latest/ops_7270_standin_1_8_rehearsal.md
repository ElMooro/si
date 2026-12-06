# ops 7270 - stand-in 1.8.0 on the real warehouse, beside Massive (read only)

**Status:** failure  
**Duration:** 1.7s  
**Finished:** 2026-12-06T21:53:16+00:00  

## Data

| failures | version |
|---|---|
| 1 | 1.8.0 |

## Log
- `21:53:14` ✅ the module of the checkout is stand-in 1.8.0
## 1. days without a session

- `21:53:15` the whole-market bank has written down 51 days without a session (newest 2026-11-26); the FMP day-file bank 1 (['2026-11-26'])
- `21:53:15`     2026-01-19 Mon: no whole-market file for 2026-01-19: recorded as no session by the whole-market bank
- `21:53:15`     2026-02-16 Mon: no whole-market file for 2026-02-16: recorded as no session by the whole-market bank
- `21:53:15`     2026-04-03 Fri: no whole-market file for 2026-04-03: recorded as no session by the whole-market bank
- `21:53:15`     2026-05-25 Mon: no whole-market file for 2026-05-25: recorded as no session by the whole-market bank
- `21:53:15`     2026-06-19 Fri: no whole-market file for 2026-06-19: recorded as no session by the whole-market bank
- `21:53:15`     2026-07-03 Fri: no whole-market file for 2026-07-03: recorded as no session by the whole-market bank
- `21:53:15`     2026-09-07 Mon: no whole-market file for 2026-09-07: recorded as no session by the whole-market bank
- `21:53:15`     2026-11-26 Thu: no whole-market file for 2026-11-26: recorded as no session by the whole-market bank
- `21:53:15` ✅ all 8 weekdays of the last 330 days without a file are answered as days without a session
- `21:53:15` ✅ a Saturday (2026-12-05) and a Sunday (2026-11-29) are answered the same way
- `21:53:15`     2026-11-26: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `21:53:15`     2026-12-05: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `21:53:15` ✅ for a holiday and a Saturday the warehouse's answer has Massive's own counts, status and no results
## 2. a session day, today and tomorrow

- `21:53:15` ✅ the newest session (2026-12-04) is still the file as kept, byte for byte (1,381,734 bytes)
- `21:53:15` ✅ a weekday that is today or still to come is not answered: ['2026-12-07', '2026-12-08']
## 3. the coins' newest days

- `21:53:16`     2026-12-05: shelf -, bank 12-06 11:20, built 12-06 00:21 | the stand-in: 383 coins from polygon-bank grouped-crypto
- `21:53:16`     2026-12-04: shelf -, bank 12-06 11:44, built 12-06 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `21:53:16`     2026-12-03: shelf -, bank 12-05 13:44, built 12-05 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `21:53:16` ✅ a day kept both as Massive's own file and as the built copy: 2026-12-05
- `21:53:16` ✗ 2026-12-05: the built copy holds 291 coins, Massive's own 360 against the dollar; 290 on both, close within 1% on 228, dollars traded 0.50 of Massive's at the median coin; of Massive's 60 largest 50 are in the built copy
- `21:53:16` yesterday (2026-12-05) is answered now: 383 coins, polygon-bank grouped-crypto
## 4. the engines' own reading, with Massive switched off for this process

- `21:53:16` ✅ a holiday: answer with 0 rows (the engines take it for a day without a session and go on)
- `21:53:16` ✅ a session: answer with 12,640 rows
- `21:53:16` ✅ the coins two days back: answer with 385 rows
- `21:53:16` ✅ an option chain, which the warehouse does not hold: HTTP 403, as a closed account answers
- `21:53:16` ✅ nothing reached Massive: no request

# ops 7270 - stand-in 1.8.0 on the real warehouse, beside Massive (read only)

**Status:** failure  
**Duration:** 6.0s  
**Finished:** 2026-12-06T21:55:07+00:00  

## Data

| failures | version |
|---|---|
| 1 | 1.8.0 |

## Log
- `21:55:01` ✅ the module of the checkout is stand-in 1.8.0
## 1. days without a session

- `21:55:01` the whole-market bank has written down 51 days without a session (newest 2026-11-26); the FMP day-file bank 1 (['2026-11-26'])
- `21:55:02`     2026-01-19 Mon: no whole-market file for 2026-01-19: recorded as no session by the whole-market bank
- `21:55:02`     2026-02-16 Mon: no whole-market file for 2026-02-16: recorded as no session by the whole-market bank
- `21:55:02`     2026-04-03 Fri: no whole-market file for 2026-04-03: recorded as no session by the whole-market bank
- `21:55:02`     2026-05-25 Mon: no whole-market file for 2026-05-25: recorded as no session by the whole-market bank
- `21:55:02`     2026-06-19 Fri: no whole-market file for 2026-06-19: recorded as no session by the whole-market bank
- `21:55:02`     2026-07-03 Fri: no whole-market file for 2026-07-03: recorded as no session by the whole-market bank
- `21:55:02`     2026-09-07 Mon: no whole-market file for 2026-09-07: recorded as no session by the whole-market bank
- `21:55:02`     2026-11-26 Thu: no whole-market file for 2026-11-26: recorded as no session by the whole-market bank
- `21:55:03` ✅ all 8 weekdays of the last 330 days without a file are answered as days without a session
- `21:55:03` ✅ a Saturday (2026-12-05) and a Sunday (2026-11-29) are answered the same way
- `21:55:03`     2026-11-26: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `21:55:04`     2026-12-05: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `21:55:04` ✅ for a holiday and a Saturday the warehouse's answer has Massive's own counts, status and no results
## 2. a session day, today and tomorrow

- `21:55:04` ✅ the newest session (2026-12-04) is still the file as kept, byte for byte (1,381,734 bytes)
- `21:55:04` ✅ a weekday that is today or still to come is not answered: ['2026-12-07', '2026-12-08']
## 3. the coins' newest days

- `21:55:04`     2026-12-05: shelf -, bank 12-06 11:20, built 12-06 00:21 | the stand-in: 383 coins from polygon-bank grouped-crypto
- `21:55:05`     2026-12-04: shelf -, bank 12-06 11:44, built 12-06 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `21:55:05`     2026-12-03: shelf -, bank 12-05 13:44, built 12-05 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `21:55:05`     built copy of 2026-12-05 (written 0.4 h after the day ended) beside Massive's own: {"built": 291, "massive": 360, "both": 290, "within_1pct": 228, "within_3pct": 265, "median_gap_pct": 0.374, "dollars_ratio": 0.5, "largest_60_in_built": 50, "largest_60_within_1pct": 48, "largest_60_dollars_ratio": 0.38}
- `21:55:05`     built copy of 2026-12-04 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 251, "within_3pct": 281, "median_gap_pct": 0.193, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.93}
- `21:55:06`     built copy of 2026-12-03 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 245, "within_3pct": 287, "median_gap_pct": 0.119, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.84}
- `21:55:06`     built copy of 2026-12-02 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 360, "both": 306, "within_1pct": 271, "within_3pct": 293, "median_gap_pct": 0.077, "dollars_ratio": 1.01, "largest_60_in_built": 52, "largest_60_within_1pct": 49, "largest_60_dollars_ratio": 1.0}
- `21:55:06`     built copy of 2026-12-01 (written 24.4 h after the day ended) beside Massive's own: {"built": 308, "massive": 358, "both": 308, "within_1pct": 274, "within_3pct": 292, "median_gap_pct": 0.123, "dollars_ratio": 27.65, "largest_60_in_built": 54, "largest_60_within_1pct": 53, "largest_60_dollars_ratio": 21.82}
- `21:55:06` ✗ a built copy written a day after its day ended agrees with Massive's own on the largest coins (4 such days)
- `21:55:06` ✅ a built copy written minutes after midnight: of Massive's 60 largest coins 50 are in it, 48 within 1% of Massive's close; dollars traded 0.38 of Massive's
- `21:55:06` yesterday (2026-12-05) is answered now: 383 coins, polygon-bank grouped-crypto
## 4. the engines' own reading, with Massive switched off for this process

- `21:55:07` ✅ a holiday: answer with 0 rows (the engines take it for a day without a session and go on)
- `21:55:07` ✅ a session: answer with 12,640 rows
- `21:55:07` ✅ the coins two days back: answer with 385 rows
- `21:55:07` ✅ an option chain, which the warehouse does not hold: HTTP 403, as a closed account answers
- `21:55:07` ✅ nothing reached Massive: no request

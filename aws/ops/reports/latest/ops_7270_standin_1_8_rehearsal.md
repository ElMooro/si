# ops 7270 - stand-in 1.8.0 on the real warehouse, beside Massive (read only)

**Status:** success  
**Duration:** 15.2s  
**Finished:** 2026-12-06T22:29:00+00:00  

## Data

| failures | version |
|---|---|
| 0 | 1.8.0 |

## Log
- `22:28:45` ✅ the module of the checkout is stand-in 1.8.0
## 1. days without a session

- `22:28:45` the whole-market bank has written down 51 days without a session (newest 2026-11-26); the FMP day-file bank 1 (['2026-11-26'])
- `22:28:46`     2026-01-19 Mon: no whole-market file for 2026-01-19: recorded as no session by the whole-market bank
- `22:28:46`     2026-02-16 Mon: no whole-market file for 2026-02-16: recorded as no session by the whole-market bank
- `22:28:46`     2026-04-03 Fri: no whole-market file for 2026-04-03: recorded as no session by the whole-market bank
- `22:28:46`     2026-05-25 Mon: no whole-market file for 2026-05-25: recorded as no session by the whole-market bank
- `22:28:46`     2026-06-19 Fri: no whole-market file for 2026-06-19: recorded as no session by the whole-market bank
- `22:28:46`     2026-07-03 Fri: no whole-market file for 2026-07-03: recorded as no session by the whole-market bank
- `22:28:46`     2026-09-07 Mon: no whole-market file for 2026-09-07: recorded as no session by the whole-market bank
- `22:28:46`     2026-11-26 Thu: no whole-market file for 2026-11-26: recorded as no session by the whole-market bank
- `22:28:48` ✅ all 8 weekdays of the last 330 days without a file are answered as days without a session
- `22:28:48` ✅ a Saturday (2026-12-05) and a Sunday (2026-11-29) are answered the same way
- `22:28:48`     2026-11-26: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `22:28:49`     2026-12-05: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `22:28:49` ✅ for a holiday and a Saturday the warehouse's answer has Massive's own counts, status and no results
## 2. a session day, today and tomorrow

- `22:28:49` ✅ the newest session (2026-12-04) is still the file as kept, byte for byte (1,381,734 bytes)
- `22:28:49` ✅ a weekday that is today or still to come is not answered: ['2026-12-07', '2026-12-08']
## 3. the coins' newest days

- `22:28:50`     2026-12-05: shelf -, bank 12-06 11:20, built 12-06 00:21 | the stand-in: 383 coins from polygon-bank grouped-crypto
- `22:28:50`     2026-12-04: shelf -, bank 12-06 11:44, built 12-06 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `22:28:51`     2026-12-03: shelf -, bank 12-05 13:44, built 12-05 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `22:28:51`     built copy of 2026-12-05 (written 0.4 h after the day ended) beside Massive's own: {"built": 291, "massive": 360, "both": 290, "within_1pct": 228, "within_3pct": 265, "median_gap_pct": 0.374, "dollars_ratio": 0.5, "largest_60_in_built": 50, "largest_60_within_1pct": 48, "largest_60_dollars_ratio": 0.38}
- `22:28:51`     built copy of 2026-12-04 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 251, "within_3pct": 281, "median_gap_pct": 0.193, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.93}
- `22:28:52`     built copy of 2026-12-03 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 245, "within_3pct": 287, "median_gap_pct": 0.119, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.84}
- `22:28:52`     built copy of 2026-12-02 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 360, "both": 306, "within_1pct": 271, "within_3pct": 293, "median_gap_pct": 0.077, "dollars_ratio": 1.01, "largest_60_in_built": 52, "largest_60_within_1pct": 49, "largest_60_dollars_ratio": 1.0}
- `22:28:52`     built copy of 2026-12-01 (written 24.4 h after the day ended) beside Massive's own: {"built": 308, "massive": 358, "both": 308, "within_1pct": 274, "within_3pct": 292, "median_gap_pct": 0.123, "dollars_ratio": 27.65, "largest_60_in_built": 54, "largest_60_within_1pct": 53, "largest_60_dollars_ratio": 21.82}
- `22:28:53` ✅ a built copy written a day after its day ended agrees with Massive's own on the largest coins (3 such days)
- `22:28:53` ⚠ a built copy written minutes after midnight is NOT a finished day: of Massive's 60 largest coins 50 are in it, 48 within 1% of Massive's close, but dollars traded are 0.38 of Massive's
- `22:28:53` yesterday (2026-12-05) is answered now: 383 coins, polygon-bank grouped-crypto
## 3b. a coin's own rows: only days finished at the source

- `22:28:54`     BTC   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.93; 12-01 x1.01; 12-02 x1.05; 12-03 x0.88; 12-04 x0.76
- `22:28:54`     ETH   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.02; 12-01 x1.36; 12-02 x1.11; 12-03 x0.92; 12-04 x0.82
- `22:28:54`     SOL   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.04; 12-01 x1.00; 12-02 x1.19; 12-03 x1.10; 12-04 x1.21
- `22:28:54`     XRP   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.91; 12-01 x0.94; 12-02 x1.61; 12-03 x1.04; 12-04 x1.00
- `22:28:55`     DOGE  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.09; 12-01 x0.96; 12-02 x1.00; 12-03 x1.13; 12-04 x1.20
- `22:28:55`     ADA   newest 2026-12-03 | withheld: 2026-12-04 and later: no | dollars over Massive's own: 11-30 x0.98; 12-01 x1.32; 12-02 x1.21; 12-03 x0.45
- `22:28:55`     AVAX  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.49; 12-01 x1.95; 12-02 x2.43; 12-03 x0.90; 12-04 x0.91
- `22:28:55`     LINK  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.22; 12-01 x1.13; 12-02 x1.20; 12-03 x0.88; 12-04 x0.88
- `22:28:55`     LTC   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.80; 12-01 x0.81; 12-02 x0.99; 12-03 x1.10; 12-04 x1.17
- `22:28:56`     SUI   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.14; 12-01 x0.94; 12-02 x1.25; 12-03 x0.62; 12-04 x0.88
- `22:28:56`     BNB   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.17; 12-01 x1.23; 12-02 x1.00; 12-03 x0.75; 12-04 x0.70
- `22:28:56`     TRX   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.55; 12-01 x0.70; 12-02 x131.47; 12-03 x0.84; 12-04 x1.00
- `22:28:56`     DOT   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.17; 12-01 x1.15; 12-02 x1.09; 12-03 x1.04; 12-04 x1.15
- `22:28:56`     UNI   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.25; 12-01 x1.18; 12-02 x1.18; 12-03 x0.95; 12-04 x1.34
- `22:28:57`     AAVE  newest 2026-12-03 | withheld: 2026-12-04 and later: no | dollars over Massive's own: 11-30 x0.98; 12-01 x1.04; 12-02 x1.61; 12-03 x0.76
- `22:28:57`     NEAR  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.15; 12-01 x0.99; 12-02 x1.29; 12-03 x1.00; 12-04 x1.11
- `22:28:57`     ATOM  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.13; 12-01 x2.70; 12-02 x0.83; 12-03 x1.21; 12-04 x1.00
- `22:28:57`     XLM   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.70; 12-01 x0.81; 12-02 x1126.66; 12-03 x0.80; 12-04 x0.80
- `22:28:57`     BCH   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.84; 12-01 x1.14; 12-02 x1.19; 12-03 x0.84; 12-04 x0.94
- `22:28:58`     HBAR  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.00; 12-01 x1.26; 12-02 x1.21; 12-03 x1.17; 12-04 x1.03
- `22:28:58`     ALGO  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.13; 12-01 x1.00; 12-02 x0.97; 12-03 x0.57; 12-04 x0.55
- `22:28:58`     FIL   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.77; 12-01 x1.40; 12-02 x1.15; 12-03 x0.84; 12-04 x1.33
- `22:28:58`     APT   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.10; 12-01 x0.62; 12-02 x0.80; 12-03 x0.99; 12-04 x1.10
- `22:28:58`     ARB   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x1.05; 12-01 x0.77; 12-02 x1.00; 12-03 x0.91; 12-04 x0.84
- `22:28:59`     OP    newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 11-30 x0.94; 12-01 x0.68; 12-02 x1.20; 12-03 x1.00; 12-04 x0.75
- `22:28:59` 25 of 25 coins answered; 123 bars put beside Massive's own; newest day handed out is (2, 2, 3) days back (fewest / median / most)
- `22:28:59` ✅ enough to judge: 25 coins, 123 bars
- `22:28:59` ✅ no bar handed out is an unfinished day (under half of Massive's dollars or a close over 1% away): 2 of 123 - ADA 2026-12-03: dollars x0.45, close 0.04% away; LINK 2026-12-04: dollars x0.88, close 1.39% away
- `22:28:59` ✅ an answer says which day it withheld: 25 of 25 answers
- `22:28:59` ✅ yesterday alone (2026-12-05) and the previous close of a coin whose yesterday is withheld are not answered
## 4. the engines' own reading, with Massive switched off for this process

- `22:28:59` ✅ a holiday: answer with 0 rows (the engines take it for a day without a session and go on)
- `22:28:59` ✅ a session: answer with 12,640 rows
- `22:28:59` ✅ the coins two days back: answer with 385 rows
- `22:28:59` ✅ an option chain, which the warehouse does not hold: HTTP 403, as a closed account answers
- `22:29:00` ✅ a kept name's bar as traded, a session over a year old (AAPL 2025-06-13): answer with 1 row
- `22:29:00` ✅ the same name on a Sunday: answer with 0 rows (the engine walks back a day)
- `22:29:00` ✅ a name nobody keeps (made up): bars HTTP 404, previous close HTTP 404 - not found, not a closed account's refusal
- `22:29:00`     a listed name the price bank does not keep (ET): HTTP 404
- `22:29:00` ✅ nothing reached Massive: no request

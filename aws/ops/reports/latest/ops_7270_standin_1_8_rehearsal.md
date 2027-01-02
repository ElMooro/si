# ops 7270 - stand-in 1.8.0 on the real warehouse, beside Massive (read only)

**Status:** success  
**Duration:** 14.5s  
**Finished:** 2026-12-07T02:54:25+00:00  

## Data

| failures | version |
|---|---|
| 0 | 1.8.0 |

## Log
- `02:54:11` ✅ the module of the checkout is stand-in 1.8.0
## 1. days without a session

- `02:54:11` the whole-market bank has written down 51 days without a session (newest 2026-11-26); the FMP day-file bank 1 (['2026-11-26'])
- `02:54:12`     2026-01-19 Mon: no whole-market file for 2026-01-19: recorded as no session by the whole-market bank
- `02:54:12`     2026-02-16 Mon: no whole-market file for 2026-02-16: recorded as no session by the whole-market bank
- `02:54:12`     2026-04-03 Fri: no whole-market file for 2026-04-03: recorded as no session by the whole-market bank
- `02:54:12`     2026-05-25 Mon: no whole-market file for 2026-05-25: recorded as no session by the whole-market bank
- `02:54:12`     2026-06-19 Fri: no whole-market file for 2026-06-19: recorded as no session by the whole-market bank
- `02:54:12`     2026-07-03 Fri: no whole-market file for 2026-07-03: recorded as no session by the whole-market bank
- `02:54:12`     2026-09-07 Mon: no whole-market file for 2026-09-07: recorded as no session by the whole-market bank
- `02:54:12`     2026-11-26 Thu: no whole-market file for 2026-11-26: recorded as no session by the whole-market bank
- `02:54:13` ✅ all 8 weekdays of the last 330 days without a file are answered as days without a session
- `02:54:14` ✅ a Saturday (2026-12-05) and a Sunday (2026-12-06) are answered the same way
- `02:54:14`     2026-11-26: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `02:54:15`     2026-12-05: Massive {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false} | the warehouse {"adjusted": true, "queryCount": 0, "resultsCount": 0, "status": "OK", "results": false}
- `02:54:15` ✅ for a holiday and a Saturday the warehouse's answer has Massive's own counts, status and no results
## 2. a session day, today and tomorrow

- `02:54:15` ✅ the newest session (2026-12-04) is still the file as kept, byte for byte (1,381,734 bytes)
- `02:54:15` ✅ a weekday that is today or still to come is not answered: ['2026-12-07', '2026-12-08', '2026-12-09']
## 3. the coins' newest days

- `02:54:16`     2026-12-06: shelf -, bank -, built 12-07 00:21 | the stand-in: nothing
- `02:54:16`     2026-12-05: shelf -, bank 12-06 11:20, built 12-07 00:21 | the stand-in: 383 coins from polygon-bank grouped-crypto
- `02:54:17`     2026-12-04: shelf -, bank 12-06 11:44, built 12-06 00:21 | the stand-in: 385 coins from polygon-bank grouped-crypto
- `02:54:17`     built copy of 2026-12-05 (written 24.4 h after the day ended) beside Massive's own: {"built": 305, "massive": 360, "both": 304, "within_1pct": 266, "within_3pct": 286, "median_gap_pct": 0.104, "dollars_ratio": 0.91, "largest_60_in_built": 53, "largest_60_within_1pct": 52, "largest_60_dollars_ratio": 0.86}
- `02:54:17`     built copy of 2026-12-04 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 251, "within_3pct": 281, "median_gap_pct": 0.193, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.93}
- `02:54:18`     built copy of 2026-12-03 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 361, "both": 307, "within_1pct": 245, "within_3pct": 287, "median_gap_pct": 0.119, "dollars_ratio": 0.88, "largest_60_in_built": 54, "largest_60_within_1pct": 50, "largest_60_dollars_ratio": 0.84}
- `02:54:18`     built copy of 2026-12-02 (written 24.4 h after the day ended) beside Massive's own: {"built": 307, "massive": 360, "both": 306, "within_1pct": 271, "within_3pct": 293, "median_gap_pct": 0.077, "dollars_ratio": 1.01, "largest_60_in_built": 52, "largest_60_within_1pct": 49, "largest_60_dollars_ratio": 1.0}
- `02:54:19`     built copy of 2026-12-01 (written 24.4 h after the day ended) beside Massive's own: {"built": 308, "massive": 358, "both": 308, "within_1pct": 274, "within_3pct": 292, "median_gap_pct": 0.123, "dollars_ratio": 27.65, "largest_60_in_built": 54, "largest_60_within_1pct": 53, "largest_60_dollars_ratio": 21.82}
- `02:54:19` ✅ a built copy written a day after its day ended agrees with Massive's own on the largest coins (4 such days)
- `02:54:19` ✅ the stand-in does not answer 2026-12-06 from the copy built at midnight
- `02:54:19` ⚠ yesterday (2026-12-06) is not answered at this hour (02:54 UTC): neither Massive's file nor a built copy is kept yet
## 3b. a coin's own rows: only days finished at the source

- `02:54:20`     BTC   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.02; 12-02 x1.06; 12-03 x0.89; 12-04 x0.77; 12-05 x0.71
- `02:54:20`     ETH   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.37; 12-02 x1.12; 12-03 x0.93; 12-04 x0.83; 12-05 x0.99
- `02:54:20`     SOL   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.00; 12-02 x1.19; 12-03 x1.10; 12-04 x1.22; 12-05 x1.00
- `02:54:20`     XRP   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.96; 12-02 x1.63; 12-03 x1.05; 12-04 x1.02; 12-05 x0.93
- `02:54:21`     DOGE  newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.96; 12-02 x1.00; 12-03 x1.13; 12-04 x1.20; 12-05 x1.27
- `02:54:21`     ADA   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x1.32; 12-02 x1.21; 12-03 x0.96; 12-04 x0.94
- `02:54:21`     AVAX  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x2.14; 12-02 x2.67; 12-03 x0.99; 12-04 x1.00
- `02:54:21`     LINK  newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.18; 12-02 x1.25; 12-03 x0.91; 12-04 x0.92; 12-05 x0.78
- `02:54:21`     LTC   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.81; 12-02 x0.99; 12-03 x1.10; 12-04 x1.17; 12-05 x1.39
- `02:54:21`     SUI   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.00; 12-02 x1.33; 12-03 x0.66; 12-04 x0.94; 12-05 x0.86
- `02:54:22`     BNB   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.25; 12-02 x1.02; 12-03 x0.76; 12-04 x0.71; 12-05 x0.63
- `02:54:22`     TRX   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.76; 12-02 x142.11; 12-03 x0.90; 12-04 x1.08; 12-05 x0.66
- `02:54:22`     DOT   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.15; 12-02 x1.09; 12-03 x1.04; 12-04 x1.15; 12-05 x1.16
- `02:54:22`     UNI   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.18; 12-02 x1.18; 12-03 x0.95; 12-04 x1.34; 12-05 x0.96
- `02:54:22`     AAVE  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x1.04; 12-02 x1.61; 12-03 x0.76; 12-04 x1.20
- `02:54:22`     NEAR  newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.94; 12-02 x1.23; 12-03 x0.95; 12-04 x1.06; 12-05 x1.17
- `02:54:23`     ATOM  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x2.70; 12-02 x0.83; 12-03 x1.21; 12-04 x1.00
- `02:54:23`     XLM   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.81; 12-02 x1126.66; 12-03 x0.80; 12-04 x0.80; 12-05 x0.82
- `02:54:23`     BCH   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x1.14; 12-02 x1.19; 12-03 x0.84; 12-04 x0.94
- `02:54:23`     HBAR  newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.22; 12-02 x1.17; 12-03 x1.13; 12-04 x1.00; 12-05 x1.00
- `02:54:23`     ALGO  newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x1.00; 12-02 x0.97; 12-03 x0.57; 12-04 x0.55
- `02:54:23`     FIL   newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x1.40; 12-02 x1.15; 12-03 x0.84; 12-04 x1.33; 12-05 x1.10
- `02:54:24`     APT   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x0.62; 12-02 x0.80; 12-03 x0.99; 12-04 x1.10
- `02:54:24`     ARB   newest 2026-12-04 | withheld: 2026-12-05 and later: no | dollars over Massive's own: 12-01 x0.77; 12-02 x1.00; 12-03 x0.91; 12-04 x0.84
- `02:54:24`     OP    newest 2026-12-05 | withheld: 2026-12-06 and later: no | dollars over Massive's own: 12-01 x0.69; 12-02 x1.22; 12-03 x1.01; 12-04 x0.76; 12-05 x0.72
- `02:54:24` 25 of 25 coins answered; 117 bars put beside Massive's own; newest day handed out is (2, 2, 3) days back (fewest / median / most)
- `02:54:24` ✅ enough to judge: 25 coins, 117 bars
- `02:54:24` ✅ no bar handed out is an unfinished day (under half of Massive's dollars or a close over 1% away): 1 of 117 - LINK 2026-12-04: dollars x0.92, close 1.39% away
- `02:54:24` ✅ an answer says which day it withheld: 25 of 25 answers
- `02:54:24` ✅ yesterday alone (2026-12-06) and the previous close of a coin whose yesterday is withheld are not answered
## 4. the engines' own reading, with Massive switched off for this process

- `02:54:25` ✅ a holiday: answer with 0 rows (the engines take it for a day without a session and go on)
- `02:54:25` ✅ a session: answer with 12,640 rows
- `02:54:25` ✅ the coins two days back: answer with 383 rows
- `02:54:25` ✅ an option chain, which the warehouse does not hold: HTTP 403, as a closed account answers
- `02:54:25` ✅ a kept name's bar as traded, a session over a year old (AAPL 2025-06-13): answer with 1 row
- `02:54:25` ✅ the same name on a Sunday: answer with 0 rows (the engine walks back a day)
- `02:54:25` ✅ a name nobody keeps (made up): bars HTTP 404, previous close HTTP 404 - not found, not a closed account's refusal
- `02:54:25`     a listed name the price bank does not keep (ET): HTTP 404
- `02:54:25` ✅ nothing reached Massive: no request

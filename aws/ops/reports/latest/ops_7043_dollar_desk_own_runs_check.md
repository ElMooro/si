# 7043 - the Dollar desk's engine: its own runs, 2026-11-29T15:16+00:00

**Status:** success  
**Duration:** 4.1s  
**Finished:** 2026-11-29T15:16:18+00:00  

## Data

| currencies | due | failed_checks | own_runs |
|---|---|---|---|
| 122 | 0 | 0 | 0 |

## Log
## 0. The code the function holds

- `15:16:15` ✅ the function holds version 1.0.0, the repo's (code changed 2026-11-29T14:38:17, 1024 MB, 300 s)
## 1. Its schedule

- `15:16:15` ✅ justhodl-dollar-desk-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
## 2. Its runs

- `15:16:17` runs of the last four days (ended, seconds, memory): [('11-29 14:39:29', 19.8, '396 of 1024 MB'), ('11-29 14:39:53', 23.9, '397 of 1024 MB')]
- `15:16:17` ✅ since first light: 0 runs, all on its schedule at 23:52 UTC, one a day (0 were due): {}
- `15:16:17` ✅ no error, timeout or memory failure in its log since first light: []
## 3. What the newest run wrote

- `15:16:17` ✅ the desk is the newest run's (11-29 14:39) and is whole: 1.0.0, 122 currencies for 167 of 184 countries, 17 blank, 1 left out
- `15:16:17` ✅ a document and a hash for each of the desk's 122 currencies (122 documents in the folder, none ever deleted; 122 written by this run, the rest unchanged)
- `15:16:17` ✅ a move against gold = the move against the dollar carried by the dollar's own against gold, on 121 currencies (0 exceptions: [])
- `15:16:17` ✅ the dollar index rebuilt from six pairs, 104.037 on 2026-11-27, against the bank's own print 104.010: 0.026% apart
- `15:16:17` against the dollar: {'pumping': 4, 'rising': 0, 'steady': 54, 'mixed': 8, 'falling': 16, 'dumping': 39} | against gold: {'pumping': 122, 'rising': 0, 'steady': 0, 'mixed': 0, 'falling': 0, 'dumping': 0}
- `15:16:17` pumping against the dollar: ['LRD', 'CRC', 'INR', 'NPR'] | dumping (first ten): ['PYG', 'COP', 'ILS', 'AUD', 'MXN', 'NOK', 'CLP', 'SZL', 'NAD', 'ZAR']
- `15:16:17` gold 3652.325 on 2026-11-27 {'1D': 2.41, '1W': 3.23, '1M': -10.05, '3M': -20.64, '6M': -18.04, 'YTD': -15.51, '1Y': -12.18}; the dollar index 104.037 {'1D': 0.26, '1W': 0.19, '1M': 1.63, '3M': 4.95, '6M': 4.85, 'YTD': 5.82, '1Y': 4.51}
- `15:16:17` notes: ["Bad prints left out over the last year (a jump of 2% or more that the next close took back): GMD 8, PGK 6, ETB 4, UZS 3, CDF 2, FJD 2, LBP 2, UGX 2, AFN 1, ALL 1, BIF 1, BWP 1, CVE 1, DJF 1, GHS 1, HNL 1, LKR 1, RUB 1, SCR 1, TJS 1, TND 1. Each currency's sheet gives the days.", 'Fixed to the dollar or an official quote, read as holding steady: AED, BBD, BSD, BZD, CUP, GTQ, GYD, HTG, JOD, LBP, MMK, MOP, MVR, MWK, MZN, NIO, OMR, QAR, SAR, SDG, TMT.', "At a record against the dollar in the bank's history: AMD (high), ARS (low), CRC (high), IDR (low), IQD (low), LAK (low), LYD (low), PHP (low), TRY (low)."]
## 4. What a visitor is handed

- `15:16:18` ✅ the site hands out the run's document (2026-11-29T14:39:29+00:00) and the Dollar desk's page loads the map
- `15:16:18` ✅ no scheduled run was due yet; the documents of first light stand

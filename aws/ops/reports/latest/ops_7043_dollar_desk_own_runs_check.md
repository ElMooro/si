# 7043 - the Dollar desk's engine: its own runs, 2026-11-29T17:10+00:00

**Status:** success  
**Duration:** 3.3s  
**Finished:** 2026-11-29T17:10:36+00:00  

## Data

| currencies | due | failed_checks | own_runs |
|---|---|---|---|
| 122 | 0 | 0 | 0 |

## Log
## 0. The code the function holds

- `17:10:33` ✅ the function holds version 1.1.0, the repo's (code changed 2026-11-29T17:00:32, 1024 MB, 300 s)
## 1. Its schedule

- `17:10:33` ✅ justhodl-dollar-desk-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
## 2. Its runs

- `17:10:35` runs of the last four days (ended, seconds, memory): [('11-29 14:39:29', 19.8, '396 of 1024 MB'), ('11-29 14:39:53', 23.9, '397 of 1024 MB'), ('11-29 17:02:44', 72.1, '396 of 1024 MB')]
- `17:10:35` ✅ since first light: 0 runs, all on its schedule at 23:52 UTC, one a day (0 were due): {}
- `17:10:35` ✅ no error, timeout or memory failure in its log since first light: []
## 3. What the newest run wrote

- `17:10:35` ✅ the desk is the newest run's (11-29 17:02) and is whole: 1.1.0, 122 currencies for 167 of 184 countries, 17 blank, 1 left out
- `17:10:35` ✅ the indexes and the shortage are in it: 103 cards (0 without a reading, the resolver was asked for 94 series, refused {}), 15 measures of 2026-11-29, 11 central banks with $118.0 m drawn, 24 holders for 2026-09; left out: []
- `17:10:35` ✅ a document and a hash for each of the desk's 122 currencies (122 documents in the folder, none ever deleted; 122 written by this run, the rest unchanged)
- `17:10:35` ✅ a move against gold = the move against the dollar carried by the dollar's own against gold, on 121 currencies (0 exceptions: [])
- `17:10:36` ✅ the dollar index rebuilt from six pairs, 104.037 on 2026-11-27, against the bank's own print 104.010: 0.026% apart
- `17:10:36` against the dollar: {'pumping': 4, 'rising': 0, 'steady': 54, 'mixed': 8, 'falling': 16, 'dumping': 39} | against gold: {'pumping': 122, 'rising': 0, 'steady': 0, 'mixed': 0, 'falling': 0, 'dumping': 0}
- `17:10:36` pumping against the dollar: ['LRD', 'CRC', 'INR', 'NPR'] | dumping (first ten): ['PYG', 'COP', 'ILS', 'AUD', 'MXN', 'NOK', 'CLP', 'SZL', 'NAD', 'ZAR']
- `17:10:36` gold 3652.325 on 2026-11-27 {'1D': 2.41, '1W': 3.23, '1M': -10.05, '3M': -20.64, '6M': -18.04, 'YTD': -15.51, '1Y': -12.18}; the dollar index 104.037 {'1D': 0.26, '1W': 0.19, '1M': 1.63, '3M': 4.95, '6M': 4.85, 'YTD': 5.82, '1Y': 4.51}
- `17:10:36` notes: ["Bad prints left out over the last year (a jump of 2% or more that the next close took back): GMD 8, PGK 6, ETB 4, UZS 3, CDF 2, FJD 2, LBP 2, UGX 2, AFN 1, ALL 1, BIF 1, BWP 1, CVE 1, DJF 1, GHS 1, HNL 1, LKR 1, RUB 1, SCR 1, TJS 1, TND 1. Each currency's sheet gives the days.", 'Fixed to the dollar or an official quote, read as holding steady: AED, BBD, BSD, BZD, CUP, GTQ, GYD, HTG, JOD, LBP, MMK, MOP, MVR, MWK, MZN, NIO, OMR, QAR, SAR, SDG, TMT.', "At a record against the dollar in the bank's history: AMD (high), ARS (low), CRC (high), IDR (low), IQD (low), LAK (low), LYD (low), PHP (low), TRY (low)."]
## 4. What a visitor is handed

- `17:10:36` ✅ the site hands out the run's document (2026-11-29T17:01:32+00:00) and the Dollar desk's page loads the map
- `17:10:36` ✅ no scheduled run was due yet; the documents of first light stand

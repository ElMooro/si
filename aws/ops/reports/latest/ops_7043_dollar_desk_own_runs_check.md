# 7043 - the Dollar desk's engine: its own runs, 2026-11-29T18:11+00:00

**Status:** success  
**Duration:** 4.2s  
**Finished:** 2026-11-29T18:11:16+00:00  

## Data

| currencies | due | failed_checks | own_runs |
|---|---|---|---|
| 131 | 2026-11-28 21:37:00+00:00 | 0 | 0 |

## Log
## 0. The code the function holds

- `18:11:12` ✅ the function holds version 1.2.0, the repo's (code changed 2026-11-29T18:03:14, 1024 MB, 300 s)
## 1. Its schedule

- `18:11:12` ✅ justhodl-dollar-desk-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
## 2. Its runs

- `18:11:15` runs of the last four days (ended, seconds, memory): [('11-29 14:39:29', 19.8, '396 of 1024 MB'), ('11-29 14:39:53', 23.9, '397 of 1024 MB'), ('11-29 17:02:44', 72.1, '396 of 1024 MB'), ('11-29 18:06:01', 25.3, '407 of 1024 MB')]
- `18:11:15` ✅ since first light: 0 runs, all on its schedule at 23:52 UTC, one a day (0 were due): {}
- `18:11:15` ✅ no error, timeout or memory failure in its log since first light: []
## 3. What the newest run wrote

- `18:11:15` ✅ the desk is the newest run's (11-29 18:06) and is whole: 1.2.0, 131 currencies for 176 of 184 countries, 8 blank, 1 left out
- `18:11:15` ✅ the indexes and the shortage are in it: 103 cards (0 without a reading, the resolver was asked for 0 series, refused {}), 15 measures of 2026-11-29, 11 central banks with $118.0 m drawn, 24 holders for 2026-09; left out: []
- `18:11:15` ✅ a document and a hash for each of the desk's 131 currencies (131 documents in the folder, none ever deleted; 131 written by this run, the rest unchanged)
- `18:11:15` ✅ a move against gold = the move against the dollar carried by the dollar's own against gold, on 130 currencies (0 exceptions: [])
- `18:11:15` ✅ 9 countries are drawn from the BIS's month-ends, each at the bank's own figure for its month and with no day or week (AOA 2026-09, AZN 2026-08, BYN 2026-10, ERN 2026-09, KGS 2026-07, MNT 2026-09, SBD 2026-09, SRD 2026-09, VUV 2026-08); 8 stay blank, each with its reason (the bank's newest month 2026-10, written 2026-11-29T18:05)
- `18:11:15` the BIS bank's first own check is due 2026-11-29 21:37 UTC; its last check was 2026-11-29T18:05:26+00:00 (by hand)
- `18:11:15` ✅ the dollar index rebuilt from six pairs, 104.037 on 2026-11-27, against the bank's own print 104.010: 0.026% apart
- `18:11:15` against the dollar: {'pumping': 4, 'rising': 0, 'steady': 62, 'mixed': 9, 'falling': 16, 'dumping': 39} | against gold: {'pumping': 123, 'rising': 0, 'steady': 0, 'mixed': 8, 'falling': 0, 'dumping': 0}
- `18:11:15` pumping against the dollar: ['LRD', 'CRC', 'INR', 'NPR'] | dumping (first ten): ['PYG', 'COP', 'ILS', 'AUD', 'MXN', 'NOK', 'CLP', 'SZL', 'NAD', 'ZAR']
- `18:11:15` gold 3652.325 on 2026-11-27 {'1D': 2.41, '1W': 3.23, '1M': -10.05, '3M': -20.64, '6M': -18.04, 'YTD': -15.51, '1Y': -12.18}; the dollar index 104.037 {'1D': 0.26, '1W': 0.19, '1M': 1.63, '3M': 4.95, '6M': 4.85, 'YTD': 5.82, '1Y': 4.51}
- `18:11:15` notes: ["Bad prints left out over the last year (a jump of 2% or more that the next close took back): GMD 8, PGK 6, ETB 4, UZS 3, CDF 2, FJD 2, LBP 2, UGX 2, AFN 1, ALL 1, BIF 1, BWP 1, CVE 1, DJF 1, GHS 1, HNL 1, LKR 1, RUB 1, SCR 1, TJS 1, TND 1. Each currency's sheet gives the days.", 'Fixed to the dollar or an official quote, read as holding steady: AED, AOA, AZN, BBD, BSD, BZD, CUP, ERN, GTQ, GYD, HTG, JOD, KGS, LBP, MMK, MOP, MVR, MWK, MZN, NIO, OMR, QAR, SAR, SDG, TMT.', "At a record against the dollar in the bank's history: AMD (high), ARS (low), CRC (high), IDR (low), IQD (low), LAK (low), LYD (low), PHP (low), TRY (low).", "Drawn from the BIS's month-ends, each at its own last month (no day, no week): AOA (September 2026), AZN (August 2026), BYN (October 2026), ERN (September 2026), KGS (July 2026), MNT (September 2026), SBD (September 2026), SRD (September 2026), VUV (August 2026)."]
## 4. What a visitor is handed

- `18:11:16` ✅ the site hands out the run's document (2026-11-29T18:05:36+00:00) and the Dollar desk's page loads the map
- `18:11:16` ✅ no scheduled run was due yet; the documents of first light stand

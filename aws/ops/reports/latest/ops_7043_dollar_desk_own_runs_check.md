# 7043 - the Dollar desk's engine: its own runs, 2026-11-30T00:18+00:00

**Status:** success  
**Duration:** 6.3s  
**Finished:** 2026-11-30T00:18:49+00:00  

## Data

| currencies | due | failed_checks | own_runs |
|---|---|---|---|
| 131 | 2026-11-29 21:37:00+00:00 | 0 | 1 |

## Log
## 0. The code the function holds

- `00:18:43` ✅ the function holds version 1.2.0, the repo's (code changed 2026-11-29T18:03:14, 1024 MB, 300 s)
## 1. Its schedule

- `00:18:44` ✅ justhodl-dollar-desk-daily: cron(52 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
## 2. Its runs

- `00:18:46` runs of the last four days (ended, seconds, memory): [('11-29 14:39:29', 19.8, '396 of 1024 MB'), ('11-29 14:39:53', 23.9, '397 of 1024 MB'), ('11-29 17:02:44', 72.1, '396 of 1024 MB'), ('11-29 18:06:01', 25.3, '407 of 1024 MB'), ('11-29 23:53:11', 21.4, '408 of 1024 MB')]
- `00:18:46` ✅ since first light: 1 runs, all on its schedule at 23:52 UTC, one a day (1 were due): {'2026-11-29': 1}
- `00:18:46` ✅ no error, timeout or memory failure in its log since first light: []
- `00:18:46` ✅ its own runs fit: [(21.4, 408)]
## 3. What the newest run wrote

- `00:18:47` ✅ the desk is the newest run's (11-29 23:53) and is whole: 1.2.0, 131 currencies for 176 of 184 countries, 8 blank, 1 left out
- `00:18:47` ✅ the run read the newest closes the bank held: currencies 2026-11-27, gold 2026-11-27 (the run was on 2026-11-29)
- `00:18:47` ✅ the indexes and the shortage are in it: 103 cards (0 without a reading, the resolver was asked for 0 series, refused {}), 15 measures of 2026-11-29, 11 central banks with $118.0 m drawn, 24 holders for 2026-09; left out: []
- `00:18:47` ✅ a document and a hash for each of the desk's 131 currencies (131 documents in the folder, none ever deleted; 15 written by this run, the rest unchanged)
- `00:18:47` ✅ a move against gold = the move against the dollar carried by the dollar's own against gold, on 130 currencies (0 exceptions: [])
- `00:18:47` ✅ 9 countries are drawn from the BIS's month-ends, each at the bank's own figure for its month and with no day or week (AOA 2026-09, AZN 2026-08, BYN 2026-10, ERN 2026-09, KGS 2026-07, MNT 2026-09, SBD 2026-09, SRD 2026-09, VUV 2026-08); 8 stay blank, each with its reason (the bank's newest month 2026-10, written 2026-11-29T18:05)
- `00:18:47` ✅ the BIS bank made its own daily check: 11-29 21:37:12 UTC (due 11-29 21:37), 192 economies, newest month 2026-10, 5.7 s, the BIS's answer unchanged since 2026-11-29T18:05
- `00:18:47` ✅ the dollar index rebuilt from six pairs, 104.031 on 2026-11-27, against the bank's own print 104.010: 0.020% apart
- `00:18:47` against the dollar: {'pumping': 4, 'rising': 0, 'steady': 63, 'mixed': 9, 'falling': 15, 'dumping': 39} | against gold: {'pumping': 123, 'rising': 0, 'steady': 0, 'mixed': 8, 'falling': 0, 'dumping': 0}
- `00:18:47` pumping against the dollar: ['LRD', 'CRC', 'INR', 'NPR'] | dumping (first ten): ['PYG', 'COP', 'ILS', 'AUD', 'MXN', 'NOK', 'CLP', 'SZL', 'NAD', 'ARS']
- `00:18:47` gold 3652.325 on 2026-11-27 {'1D': 2.41, '1W': 3.23, '1M': -10.05, '3M': -20.64, '6M': -18.04, 'YTD': -15.51, '1Y': -12.18}; the dollar index 104.031 {'1D': 0.25, '1W': 0.19, '1M': 1.62, '3M': 4.95, '6M': 4.84, 'YTD': 5.82, '1Y': 4.5}
- `00:18:47` notes: ["Bad prints left out over the last year (a jump of 2% or more that the next close took back): GMD 8, PGK 6, ETB 4, UZS 3, CDF 2, FJD 2, LBP 2, UGX 2, AFN 1, ALL 1, BIF 1, BWP 1, CVE 1, DJF 1, GHS 1, HNL 1, LKR 1, RUB 1, SCR 1, TJS 1, TND 1. Each currency's sheet gives the days.", 'Fixed to the dollar or an official quote, read as holding steady: AED, AOA, AZN, BBD, BSD, BZD, CUP, ERN, GTQ, GYD, HTG, JOD, KGS, LBP, MMK, MOP, MVR, MWK, MZN, NIO, OMR, QAR, SAR, SDG, TMT.', "At a record against the dollar in the bank's history: AMD (high), ARS (low), CRC (high), IDR (low), IQD (low), LAK (low), LYD (low), PHP (low), TRY (low).", "Drawn from the BIS's month-ends, each at its own last month (no day, no week): AOA (September 2026), AZN (August 2026), BYN (October 2026), ERN (September 2026), KGS (July 2026), MNT (September 2026), SBD (September 2026), SRD (September 2026), VUV (August 2026)."]
## 4. What a visitor is handed

- `00:18:49` ✅ the site hands out the run's document (2026-11-29T23:52:49+00:00) and the Dollar desk's page loads the map
- `00:18:49` ✅ the engine ran on its own, once a day, and the documents are its newest run's

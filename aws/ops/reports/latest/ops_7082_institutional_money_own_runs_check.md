# 7082 - the Institutional money engines' own runs, 2026-11-30T12:46+00:00 (read-only)

**Status:** success  
**Duration:** 19.1s  
**Finished:** 2026-11-30T12:46:59+00:00  

## Data

| 13f_harvest_own_runs | etf_bank_own_runs | etf_universe_own_runs | failed_checks | institutions_own_runs |
|---|---|---|---|---|
| 1 | 1 | 1 | 0 | 0 |

## Log
## justhodl-13f-harvest

- `12:46:41` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:48:04, 1536 MB, 900 s)
- `12:46:41` ✅ justhodl-13f-harvest-daily: cron(23 9 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `12:46:44` every run since first light (ended, seconds, memory): [('11-30 06:06:52', 2.1, '211 of 1536 MB'), ('11-30 09:23:23', 1.7, '211 of 1536 MB')]
- `12:46:44` ✅ since first light: 1 runs of its own, all on its schedule at 09:23 UTC, one a day (1 were due): {'2026-11-30': 1}
- `12:46:44` ✅ its own runs fit: [(1.7, 211)]
- `12:46:44` ✅ no error, timeout or memory failure in its log: []
- `12:46:44` all its runs so far: 6 GB-seconds, about $0.0001 of Lambda time; a run a day at this size is about $0.00 a month
## justhodl-etf-bank

- `12:46:44` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T04:47:41, 1536 MB, 900 s)
- `12:46:44` ✅ justhodl-etf-bank-daily: cron(40 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `12:46:49` every run since first light (ended, seconds, memory): [('11-30 05:00:55', 392.4, '950 of 1536 MB'), ('11-30 11:45:42', 312.6, '949 of 1536 MB')]
- `12:46:49` ✅ since first light: 1 runs of its own, all on its schedule at 11:40 UTC, one a day (1 were due): {'2026-11-30': 1}
- `12:46:49` ✅ its own runs fit: [(312.6, 949)]
- `12:46:49` ✅ no error, timeout or memory failure in its log: []
- `12:46:49` all its runs so far: 1058 GB-seconds, about $0.0176 of Lambda time; a run a day at this size is about $0.23 a month
## justhodl-etf-universe

- `12:46:49` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:19:34, 3008 MB, 900 s)
- `12:46:49` ✅ justhodl-etf-universe-daily: cron(12 12 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `12:46:53` every run since first light (ended, seconds, memory): [('11-30 05:24:30', 176.9, '1599 of 3008 MB'), ('11-30 12:13:35', 78.2, '1723 of 3008 MB')]
- `12:46:53` ✅ since first light: 1 runs of its own, all on its schedule at 12:12 UTC, one a day (1 were due): {'2026-11-30': 1}
- `12:46:53` ✅ its own runs fit: [(78.2, 1723)]
- `12:46:53` ✅ no error, timeout or memory failure in its log: []
- `12:46:53` all its runs so far: 749 GB-seconds, about $0.0125 of Lambda time; a run a day at this size is about $0.11 a month
## justhodl-institutions

- `12:46:54` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:42:39, 6144 MB, 900 s)
- `12:46:54` ✅ justhodl-institutions-daily: cron(22 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `12:46:57` every run since first light (ended, seconds, memory): [('11-30 04:28:12', 318.1, '2840 of 3008 MB')]
- `12:46:57` its first own run is due 2026-11-30 23:22 UTC: nothing of its own to judge yet (the run by hand ended before 04:28:30 UTC)
- `12:46:57` ✅ no error, timeout or memory failure in its log: []
- `12:46:57` all its runs so far: 934 GB-seconds, about $0.0156 of Lambda time; a run a day at this size is about $0.47 a month
## What the ETF bank holds

- `12:46:57` manifest: version 1.0.0, generated 2026-11-30T11:45:42+00:00 (1.0 h ago), run 312.5 s, universe 7450 funds as of 2026-11-29
- `12:46:57` ✅ the bank's manifest is less than a day old
- `12:46:57` ishares   528 funds; newest day ['2026-11-27']; 243 with two days or more, 243 with 60 or more; this run: ok, 151 requests, errors {'workbook status 400': 37, 'iShares workbook sheets': 3, 'workbooks read': 110}
- `12:46:57` ✅ ishares: read, 528 funds on file
- `12:46:57` ssga      188 funds; newest day ['2026-11-27']; 185 with two days or more, 0 with 60 or more; this run: ok, 1 requests, errors {}
- `12:46:57` ✅ ssga: read, 188 funds on file
- `12:46:57` invesco   251 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 373 requests, errors {"not this fund's document": 110, 'holdings status 500': 12, 'holdings left for the next run': 108}
- `12:46:57` ✅ invesco: read, 251 funds on file
- `12:46:58` proshares 191 funds; newest day ['2026-11-27']; 191 with two days or more, 189 with 60 or more; this run: ok, 191 requests, errors {}
- `12:46:58` ✅ proshares: read, 191 funds on file
- `12:46:58` direxion  138 funds; newest day ['2026-11-30']; 138 with two days or more, 0 with 60 or more; this run: ok, 198 requests, errors {"not this fund's file": 29, 'status 403': 31}
- `12:46:58` ✅ direxion: read, 138 funds on file
- `12:46:58` fmp       7299 funds; newest day ['2026-11-29']; 0 with two days or more, 0 with 60 or more; this run: ok, 0 requests, errors {}
- `12:46:58` ✅ fmp: read, 7299 funds on file
- `12:46:58` ✅ issuers' own figures: $8.19tn in 1296 funds
- `12:46:58` iShares workbooks read so far: 243 of 528 funds (150 a run, largest first); holdings kept this run: {'direxion': 138, 'ishares': 110}
- `12:46:58` funds' holdings on file: 381
## The bank's shares against ETF Global's, on trading-day neighbours

- `12:46:59` ETF Global rows on file: 5869 funds (['2026-10.json.gz', '2026-11.json.gz']); its newest day 2026-11-27
- `12:46:59` ishares   fund-days compared 6304: equal within 0.01% on 99.3%, within 0.5% on 99.4%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `12:46:59` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6304 fund-days
- `12:46:59` ssga      fund-days compared 371: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `12:46:59` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `12:46:59` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `12:46:59` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `12:46:59` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `12:46:59` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `12:46:59` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
## What the ETF universe published

- `12:46:59` version 1.0.0, generated 2026-11-30T12:12:17+00:00 (0.6 h ago), as of 2026-11-30, run 67.2 s
- `12:46:59` totals {"funds": 7392, "current": 7255, "aum": 18698037804516, "w1": 11298002060, "w5": 63588343707, "w20": 215259226594, "in5": 1649, "out5": 1387}
- `12:46:59` sources {"funds": {"etfg": 5452, "issuer": 480, "fmp": 1460}, "aum_usd": {"etfg": 11244255680091, "issuer": 5107851189140, "fmp": 2345930935285}, "holdings": {"FMP holdings file": 6274, "none": 737, "Direxion daily file": 138, "iShares fund download": 243}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 104, "round_trips_netted": 91}
- `12:46:59` ledgers it read were written: {'ishares': '2026-11-30T11:45:41+00:00', 'ssga': '2026-11-30T11:40:41+00:00', 'invesco': '2026-11-30T11:41:07+00:00', 'proshares': '2026-11-30T11:40:43+00:00', 'direxion': '2026-11-30T11:40:58+00:00', 'fmp': '2026-11-30T11:40:58+00:00'}
- `12:46:59` ✅ the universe's headline is less than a day old
- `12:46:59` ✅ 7392 funds, 7255 current; 480 from their issuers' own figures, 5452 from ETF Global, 1460 estimated
- `12:46:59` ✅ aum by asset class sums to the whole: 18698037804516 against 18698037804516
- `12:46:59` ✅ w1 by asset class sums to the whole: 11298002060 against 11298002060
- `12:46:59` ✅ w5 by asset class sums to the whole: 63588343707 against 63588343707
- `12:46:59` ✅ w20 by asset class sums to the whole: 215259226594 against 215259226594
- `12:46:59` in5       [('VOO', 14423, 1.396, 'etfg', None), ('SPY', 10525, 1.352, 'etfg', None), ('QQQ', 5752, 1.26, 'etfg', None), ('SOXL', 2998, 19.849, 'etfg', None), ('QQQM', 2857, 2.687, 'etfg', None), ('SGOV', 2502, 2.056, 'issuer', None)]
- `12:46:59` out5      [('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -2080, -4.472, 'issuer', None), ('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('GLD', -1206, -0.994, 'etfg', None), ('IQMM', -840, -4.667, 'issuer', None), ('XLV', -831, -1.719, 'etfg', None)]
- `12:46:59` in5_pct   [('ENHV', 687, 95.747, 'etfg', None), ('SVIX', 261, 58.772, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 34.578, 'etfg', None), ('AGGM', 50, 27.645, 'etfg', None), ('FXN', 316, 26.842, 'etfg', 'Nov 16 a day set aside'), ('KRE', 960, 23.621, 'etfg', None)]
- `12:46:59` out5_pct  [('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -441, -71.14, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 'etfg', None), ('VXX', -164, -37.014, 'etfg', None), ('GCOR', -282, -33.139, 'etfg', None)]
- `12:46:59` SPY: source etfg, as of 2026-11-27, 41 days, 1d 1828 5d 10525 20d 10728 60d None ($m), holdings 505 from FMP holdings file
- `12:46:59` IVV: source issuer, as of 2026-11-27, 130 days, 1d 585 5d -428 20d 8468 60d 11447 ($m), holdings 509 from iShares fund download
- `12:46:59` QQQ: source etfg, as of 2026-11-27, 41 days, 1d 1078 5d 5752 20d 21180 60d None ($m), holdings 106 from FMP holdings file
- `12:46:59` TQQQ: source issuer, as of 2026-11-27, 130 days, 1d -124 5d 1170 20d 4682 60d 5747 ($m), holdings 129 from FMP holdings file
- `12:46:59` SOXL: source etfg, as of 2026-11-27, 41 days, 1d 487 5d 2998 20d 6497 60d None ($m), holdings 44 from Direxion daily file
## What the institutions engine published

- `12:46:59` version 1.0.0, generated 2026-11-30T04:22:55+00:00 (8.4 h ago), 2026-06-30 against 2026-03-31; quarters on file 14; state: period 2026-06-30, unfolded False, updated 2026-11-30T04:22:55+00:00
- `12:46:59` totals {"managers": 8857, "managers_in_both": 8455, "value_usd": 74969202270273, "bought_usd": 5970650307489, "sold_usd": 5241543390856, "net_usd": 729106916678, "securities": 25979, "stocks_value_usd": 65105250574219, "etfs_value_usd": 9658610542873, "etfs_net_usd": 381839902472, "stocks_net_usd": 521638160959, "new_listings_value_usd": 865201198185, "gone_value_usd": 133159246225}
- `12:46:59` ✅ 8857 managers, 99.73% of dollars named, 14 quarters
- `12:46:59` it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is set)
- `12:46:59` ✅ the quarter published: 2026-06-30 against 2026-03-31 (the September quarter follows the first run that finds the harvest: 23:22 UTC on 2026-11-30)
## What the 13F harvest holds

- `12:46:59` manifest: generated 2026-11-30T09:23:23+00:00 (3.4 h ago), first day 2026-09-01 after 01jun2026-31aug2026_form13f.zip; 9804 filings in the index, 9804 read, 4230229 rows, 0 left; read in its last run 0 (0 rows); not read {}; throttled False; 1.6 s
- `12:46:59` by quarter: {'2026-09-30': {'filings': 8991, 'filers': 8875}, '2026-06-30': {'filings': 192, 'filers': 180}, '2026-03-31': {'filings': 102, 'filers': 94}, '2025-12-31': {'filings': 83, 'filers': 80}, '2025-09-30': {'filings': 52, 'filers': 50}, '2025-06-30': {'filings': 41, 'filers': 40}, '2025-03-31': {'filings': 42, 'filers': 41}, '2024-12-31': {'filings': 40, 'filers': 36}}; newest filing day 2026-11-27; by filing day {'2026-11-27': 19, '2026-11-25': 16, '2026-11-24': 13, '2026-11-23': 7, '2026-11-20': 16, '2026-11-19': 33}
- `12:46:59` ✅ the harvest is less than a day old, nothing waits beyond a day's filings, the SEC did not refuse it
- `12:46:59` ✅ sec-datasets/harvest13f/harvest-2026-09-01.zip (104.3 MB, written 11-30 06:01) is the file the bank's state names
- `12:46:59` ✅ the September quarter: 8875 managers' reports
- `12:46:59` ✅ the four engines are as they should be

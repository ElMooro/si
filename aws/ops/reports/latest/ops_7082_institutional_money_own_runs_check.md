# 7082 - the Institutional money engines' own runs, 2026-11-30T05:27+00:00 (read-only)

**Status:** success  
**Duration:** 18.0s  
**Finished:** 2026-11-30T05:27:56+00:00  

## Data

| etf_bank_own_runs | etf_universe_own_runs | failed_checks | institutions_own_runs |
|---|---|---|---|
| 0 | 0 | 0 | 0 |

## Log
## justhodl-etf-bank

- `05:27:39` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T04:47:41, 1536 MB, 900 s)
- `05:27:39` ✅ justhodl-etf-bank-daily: cron(40 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `05:27:42` every run since first light (ended, seconds, memory): [('11-30 05:00:55', 392.4, '950 of 1536 MB')]
- `05:27:42` its first own run is due 2026-11-30 11:40 UTC: nothing of its own to judge yet (the run by hand ended before 05:01:00 UTC)
- `05:27:42` ✅ no error, timeout or memory failure in its log: []
- `05:27:42` all its runs so far: 589 GB-seconds, about $0.0098 of Lambda time; a run a day at this size is about $0.29 a month
## justhodl-etf-universe

- `05:27:43` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:19:34, 3008 MB, 900 s)
- `05:27:43` ✅ justhodl-etf-universe-daily: cron(12 12 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `05:27:45` every run since first light (ended, seconds, memory): [('11-30 05:24:30', 176.9, '1599 of 3008 MB')]
- `05:27:45` its first own run is due 2026-11-30 12:12 UTC: nothing of its own to judge yet (the run by hand ended before 05:25:00 UTC)
- `05:27:45` ✅ no error, timeout or memory failure in its log: []
- `05:27:45` all its runs so far: 520 GB-seconds, about $0.0087 of Lambda time; a run a day at this size is about $0.26 a month
## justhodl-institutions

- `05:27:46` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:19:58, 3008 MB, 900 s)
- `05:27:46` ✅ justhodl-institutions-daily: cron(22 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `05:27:52` every run since first light (ended, seconds, memory): [('11-30 04:28:12', 318.1, '2840 of 3008 MB')]
- `05:27:52` its first own run is due 2026-11-30 23:22 UTC: nothing of its own to judge yet (the run by hand ended before 04:28:30 UTC)
- `05:27:52` ✅ no error, timeout or memory failure in its log: []
- `05:27:52` all its runs so far: 934 GB-seconds, about $0.0156 of Lambda time; a run a day at this size is about $0.47 a month
## What the ETF bank holds

- `05:27:52` manifest: version 1.0.0, generated 2026-11-30T05:00:55+00:00 (0.4 h ago), run 392.3 s, universe 7450 funds as of 2026-11-29
- `05:27:52` ✅ the bank's manifest is less than a day old
- `05:27:53` ishares   528 funds; newest day ['2026-11-27']; 133 with two days or more, 133 with 60 or more; this run: ok, 151 requests, errors {'workbook status 400': 14, 'iShares workbook sheets': 3, 'workbooks read': 133}
- `05:27:53` ✅ ishares: read, 528 funds on file
- `05:27:53` ssga      188 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 1 requests, errors {}
- `05:27:53` ✅ ssga: read, 188 funds on file
- `05:27:53` invesco   251 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 373 requests, errors {"not this fund's document": 110, 'holdings status 500': 12, 'holdings left for the next run': 108}
- `05:27:53` ✅ invesco: read, 251 funds on file
- `05:27:53` proshares 191 funds; newest day ['2026-11-27']; 191 with two days or more, 189 with 60 or more; this run: ok, 191 requests, errors {}
- `05:27:53` ✅ proshares: read, 191 funds on file
- `05:27:54` direxion  138 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 198 requests, errors {"not this fund's file": 29, 'status 403': 31}
- `05:27:54` ✅ direxion: read, 138 funds on file
- `05:27:54` fmp       7299 funds; newest day ['2026-11-29']; 0 with two days or more, 0 with 60 or more; this run: ok, 0 requests, errors {}
- `05:27:54` ✅ fmp: read, 7299 funds on file
- `05:27:54` ✅ issuers' own figures: $8.16tn in 1296 funds
- `05:27:54` iShares workbooks read so far: 133 of 528 funds (150 a run, largest first); holdings kept this run: {'direxion': 138, 'ishares': 133}
- `05:27:54` funds' holdings on file: 271
## The bank's shares against ETF Global's, on trading-day neighbours

- `05:27:55` ETF Global rows on file: 5869 funds (['2026-10.json.gz', '2026-11.json.gz']); its newest day 2026-11-27
- `05:27:55` ishares   fund-days compared 3664: equal within 0.01% on 98.9%, within 0.5% on 99.0%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `05:27:55` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.8% of 3664 fund-days
- `05:27:55` ssga      fund-days compared 186: equal within 0.01% on 69.4%, within 0.5% on 99.5%, a split apart on 0; furthest [('XLKM', '2026-11-25', 20197, 20000)]
- `05:27:55` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `05:27:55` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `05:27:55` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `05:27:55` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `05:27:55` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `05:27:55` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
## What the ETF universe published

- `05:27:55` version 1.0.0, generated 2026-11-30T05:21:33+00:00 (0.1 h ago), as of 2026-11-27, run 133.0 s
- `05:27:55` totals {"funds": 7392, "current": 7254, "aum": 18697932104843, "w1": 10906028504, "w5": 63641718904, "w20": 214967339664, "in5": 1641, "out5": 1388}
- `05:27:55` sources {"funds": {"etfg": 5564, "fmp": 1460, "issuer": 368}, "aum_usd": {"etfg": 11458477542849, "fmp": 2345930935285, "issuer": 4893523626709}, "holdings": {"FMP holdings file": 6384, "none": 737, "Direxion daily file": 138, "iShares fund download": 133}, "funds_in_both_issuer_and_etf_global": 307, "splits_taken_out": 12, "days_set_aside": 98, "round_trips_netted": 90}
- `05:27:55` ledgers it read were written: {'ishares': '2026-11-30T05:00:55+00:00', 'ssga': '2026-11-30T04:54:32+00:00', 'invesco': '2026-11-30T04:54:49+00:00', 'proshares': '2026-11-30T04:54:35+00:00', 'direxion': '2026-11-30T04:54:45+00:00', 'fmp': '2026-11-30T04:54:45+00:00'}
- `05:27:55` ✅ the universe's headline is less than a day old
- `05:27:55` ✅ 7392 funds, 7254 current; 368 from their issuers' own figures, 5564 from ETF Global, 1460 estimated
- `05:27:55` ✅ aum by asset class sums to the whole: 18697932104843 against 18697932104843
- `05:27:55` ✅ w1 by asset class sums to the whole: 10906028504 against 10906028504
- `05:27:55` ✅ w5 by asset class sums to the whole: 63641718904 against 63641718904
- `05:27:55` ✅ w20 by asset class sums to the whole: 214967339664 against 214967339664
- `05:27:55` in5       [('VOO', 14423, 1.396, 'etfg', None), ('SPY', 10525, 1.352, 'etfg', None), ('QQQ', 5752, 1.26, 'etfg', None), ('SOXL', 2998, 19.849, 'etfg', None), ('QQQM', 2857, 2.687, 'etfg', None), ('SGOV', 2502, 2.056, 'issuer', None)]
- `05:27:55` out5      [('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -2080, -4.472, 'issuer', None), ('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('GLD', -1206, -0.994, 'etfg', None), ('IQMM', -840, -4.667, 'issuer', None), ('XLV', -831, -1.719, 'etfg', None)]
- `05:27:55` in5_pct   [('ENHV', 687, 95.747, 'etfg', None), ('SVIX', 261, 58.772, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 34.578, 'etfg', None), ('AGGM', 50, 27.645, 'etfg', None), ('FXN', 316, 26.842, 'etfg', 'Nov 16 a day set aside'), ('KRE', 960, 23.621, 'etfg', None)]
- `05:27:55` out5_pct  [('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -441, -71.14, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 'etfg', None), ('VXX', -164, -37.014, 'etfg', None), ('GCOR', -282, -33.139, 'etfg', None)]
- `05:27:55` SPY: source etfg, as of 2026-11-27, 41 days, 1d 1828 5d 10525 20d 10728 60d None ($m), holdings 505 from FMP holdings file
- `05:27:55` IVV: source issuer, as of 2026-11-27, 130 days, 1d 585 5d -428 20d 8468 60d 11447 ($m), holdings 509 from iShares fund download
- `05:27:55` QQQ: source etfg, as of 2026-11-27, 41 days, 1d 1078 5d 5752 20d 21180 60d None ($m), holdings 106 from FMP holdings file
- `05:27:55` TQQQ: source issuer, as of 2026-11-27, 130 days, 1d -124 5d 1170 20d 4682 60d 5747 ($m), holdings 129 from FMP holdings file
- `05:27:55` SOXL: source etfg, as of 2026-11-27, 41 days, 1d 487 5d 2998 20d 6497 60d None ($m), holdings 44 from Direxion daily file
## What the institutions engine published

- `05:27:55` version 1.0.0, generated 2026-11-30T04:22:55+00:00 (1.1 h ago), 2026-06-30 against 2026-03-31; quarters on file 14; state: period 2026-06-30, unfolded False, updated 2026-11-30T04:22:55+00:00
- `05:27:55` totals {"managers": 8857, "managers_in_both": 8455, "value_usd": 74969202270273, "bought_usd": 5970650307489, "sold_usd": 5241543390856, "net_usd": 729106916678, "securities": 25979, "stocks_value_usd": 65105250574219, "etfs_value_usd": 9658610542873, "etfs_net_usd": 381839902472, "stocks_net_usd": 521638160959, "new_listings_value_usd": 865201198185, "gone_value_usd": 133159246225}
- `05:27:55` ✅ 8857 managers, 99.73% of dollars named, 14 quarters
- `05:27:55` it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is set)
- `05:27:56` 13F harvest files in the warehouse (the September quarter, read straight from the SEC): none yet
- `05:27:56` ✅ the three engines are as they should be

# 7082 - the Institutional money engines' own runs, 2026-11-30T23:51+00:00 (read-only)

**Status:** success  
**Duration:** 17.4s  
**Finished:** 2026-11-30T23:51:37+00:00  

## Data

| 13f_harvest_own_runs | etf_bank_own_runs | etf_universe_own_runs | failed_checks | institutions_own_runs |
|---|---|---|---|---|
| 1 | 1 | 1 | 0 | 1 |

## Log
## justhodl-13f-harvest

- `23:51:20` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:48:04, 1536 MB, 900 s)
- `23:51:20` ✅ justhodl-13f-harvest-daily: cron(23 9 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `23:51:22` every run since first light (ended, seconds, memory): [('11-30 06:06:52', 2.1, '211 of 1536 MB'), ('11-30 09:23:23', 1.7, '211 of 1536 MB')]
- `23:51:22` ✅ since first light: 1 runs of its own, all on its schedule at 09:23 UTC, one a day (1 were due): {'2026-11-30': 1}
- `23:51:22` ✅ its own runs fit: [(1.7, 211)]
- `23:51:22` ✅ no error, timeout or memory failure in its log: []
- `23:51:22` all its runs so far: 6 GB-seconds, about $0.0001 of Lambda time; a run a day at this size is about $0.00 a month
## justhodl-etf-bank

- `23:51:23` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T21:25:59, 2048 MB, 900 s)
- `23:51:23` ✅ justhodl-etf-bank-daily: cron(40 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `23:51:27` every run since first light (ended, seconds, memory): [('11-30 05:00:55', 392.4, '950 of 1536 MB'), ('11-30 11:45:42', 312.6, '949 of 1536 MB')]
- `23:51:27` ✅ since first light: 1 runs of its own, all on its schedule at 11:40 UTC, one a day (1 were due): {'2026-11-30': 1}
- `23:51:27` ✅ its own runs fit: [(312.6, 949)]
- `23:51:27` ✅ no error, timeout or memory failure in its log: []
- `23:51:27` all its runs so far: 1058 GB-seconds, about $0.0176 of Lambda time; a run a day at this size is about $0.23 a month
## justhodl-etf-universe

- `23:51:27` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T21:13:29, 3008 MB, 900 s)
- `23:51:28` ✅ justhodl-etf-universe-daily: cron(12 12 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `23:51:32` every run since first light (ended, seconds, memory): [('11-30 05:24:30', 176.9, '1599 of 3008 MB'), ('11-30 12:13:35', 78.2, '1723 of 3008 MB'), ('11-30 13:27:41', 92.2, '1719 of 3008 MB'), ('11-30 14:00:45', 79.2, '1699 of 3008 MB'), ('11-30 15:02:52', 94.6, '1695 of 3008 MB'), ('11-30 18:38:47', 169.8, '1925 of 3008 MB')]
- `23:51:32` started by hand after first light, disclosed (not its own): [('11-30 13:27:41', 92.2), ('11-30 14:00:45', 79.2), ('11-30 15:02:52', 94.6), ('11-30 18:38:47', 169.8)]
- `23:51:32` ✅ since first light: 1 runs of its own, all on its schedule at 12:12 UTC, one a day (1 were due): {'2026-11-30': 1}
- `23:51:32` ✅ its own runs fit: [(78.2, 1723)]
- `23:51:32` ✅ no error, timeout or memory failure in its log: []
- `23:51:32` all its runs so far: 2030 GB-seconds, about $0.0338 of Lambda time; a run a day at this size is about $0.25 a month
## justhodl-institutions

- `23:51:32` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:24:19, 6144 MB, 900 s)
- `23:51:32` ✅ justhodl-institutions-daily: cron(22 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `23:51:35` every run since first light (ended, seconds, memory): [('11-30 04:28:12', 318.1, '2840 of 3008 MB'), ('11-30 23:28:00', 354.4, '2910 of 6144 MB')]
- `23:51:35` ✅ since first light: 1 runs of its own, all on its schedule at 23:22 UTC, one a day (1 were due): {'2026-11-30': 1}
- `23:51:35` ✅ its own runs fit: [(354.4, 2910)]
- `23:51:35` ✅ no error, timeout or memory failure in its log: []
- `23:51:35` all its runs so far: 3061 GB-seconds, about $0.0510 of Lambda time; a run a day at this size is about $1.06 a month
## What the ETF bank holds

- `23:51:35` manifest: version 1.0.0, generated 2026-11-30T11:45:42+00:00 (12.1 h ago), run 312.5 s, universe 7450 funds as of 2026-11-29
- `23:51:35` ✅ the bank's manifest is less than a day old
- `23:51:35` ishares   528 funds; newest day ['2026-11-27']; 243 with two days or more, 243 with 60 or more; this run: ok, 151 requests, errors {'workbook status 400': 37, 'iShares workbook sheets': 3, 'workbooks read': 110}
- `23:51:35` ✅ ishares: read, 528 funds on file
- `23:51:35` ssga      188 funds; newest day ['2026-11-27']; 185 with two days or more, 0 with 60 or more; this run: ok, 1 requests, errors {}
- `23:51:35` ✅ ssga: read, 188 funds on file
- `23:51:35` invesco   251 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 373 requests, errors {"not this fund's document": 110, 'holdings status 500': 12, 'holdings left for the next run': 108}
- `23:51:35` ✅ invesco: read, 251 funds on file
- `23:51:35` proshares 191 funds; newest day ['2026-11-27']; 191 with two days or more, 189 with 60 or more; this run: ok, 191 requests, errors {}
- `23:51:35` ✅ proshares: read, 191 funds on file
- `23:51:35` direxion  138 funds; newest day ['2026-11-30']; 138 with two days or more, 0 with 60 or more; this run: ok, 198 requests, errors {"not this fund's file": 29, 'status 403': 31}
- `23:51:35` ✅ direxion: read, 138 funds on file
- `23:51:35` fmp       7299 funds; newest day ['2026-11-29']; 0 with two days or more, 0 with 60 or more; this run: ok, 0 requests, errors {}
- `23:51:35` ✅ fmp: read, 7299 funds on file
- `23:51:35` ✅ issuers' own figures: $8.19tn in 1296 funds
- `23:51:35` iShares workbooks read so far: 243 of 528 funds (150 a run, largest first); asked and not read: 0 {}; holdings kept this run: {'direxion': 138, 'ishares': 110}
- `23:51:36` funds' holdings on file: 381
## The bank's shares against ETF Global's, on trading-day neighbours

- `23:51:36` ETF Global rows on file: 5869 funds (['2026-10.json.gz', '2026-11.json.gz']); its newest day 2026-11-27
- `23:51:36` ishares   fund-days compared 6304: equal within 0.01% on 99.3%, within 0.5% on 99.4%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `23:51:36` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6304 fund-days
- `23:51:36` ssga      fund-days compared 371: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `23:51:36` invesco   fund-days compared 251: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `23:51:36` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 251 fund-days
- `23:51:36` proshares fund-days compared 4208: equal within 0.01% on 92.4%, within 0.5% on 93.0%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `23:51:36` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 98.3% of 4208 fund-days
- `23:51:36` direxion  fund-days compared 136: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `23:51:36` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 136 fund-days
## What the ETF universe published

- `23:51:36` version 1.1.0, generated 2026-11-30T18:35:57+00:00 (5.3 h ago), as of 2026-11-27, run 134.8 s
- `23:51:36` totals {"funds": 5962, "current": 5826, "aum": 15838507326226, "w1": 7721245046, "w5": 62840314097, "w20": 215602597289, "in5": 1673, "out5": 1367}
- `23:51:36` sources {"funds": {"etfg": 5452, "issuer": 434, "fmp": 76}, "aum_usd": {"etfg": 11324885315445, "issuer": 4475644118433, "fmp": 37977892348}, "holdings": {"FMP holdings file": 4193, "none": 115, "Direxion daily file": 138, "Innovator holdings file": 179, "iShares fund download": 243, "Global X full holdings file": 116, "ProShares daily holdings file": 160, "First Trust holdings page": 331, "VanEck holdings workbook": 92, "KraneShares holdings file": 26, "YieldMax holdings file": 62, "State Street daily holdings workbook": 185, "ARK daily holdings file": 8, "Vanguard holdings service (month-end)": 114}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 101, "round_trips_netted": 94, "mutual_fund_share_classes_left_out": 10, "not_trading_left_out": 1529, "assets_taken_from_holdings": 3, "whole_fund_files_scaled_to_the_etf": 72, "lines_not_the_us_security": {"Innovator holdings file": 88, "FMP holdings file": 1953, "iShares fund download": 48430, "ProShares daily holdings file": 128, "Global X full holdings file": 300, "ARK daily holdings file": 18, "First Trust holdings page": 218, "VanEck holdings workbook": 58, "State Street daily holdings workbook": 3813, "Vanguard holdings service (month-end)": 4071, "KraneShares holdings file": 45, "YieldMax holdings file": 32}, "us_exchanges": ["bats", "cboe bzx", "iex", "nasdaq", "new york stock exchange inc.", "nyse", "nyse american", "nyse arca", "nyse mkt llc", "txe"]}
- `23:51:36` ledgers it read were written: {'ishares': '2026-11-30T11:45:41+00:00', 'ssga': '2026-11-30T11:40:41+00:00', 'invesco': '2026-11-30T11:41:07+00:00', 'proshares': '2026-11-30T11:40:43+00:00', 'direxion': '2026-11-30T11:40:58+00:00', 'fmp': '2026-11-30T11:40:58+00:00'}
- `23:51:36` ✅ the universe's headline is less than a day old
- `23:51:36` ✅ 5962 funds, 5826 current; 434 from their issuers' own figures, 5452 from ETF Global, 76 estimated
- `23:51:36` ✅ aum by asset class sums to the whole: 15838507326226 against 15838507326226
- `23:51:36` ✅ w1 by asset class sums to the whole: 7721245046 against 7721245046
- `23:51:36` ✅ w5 by asset class sums to the whole: 62840314097 against 62840314097
- `23:51:36` ✅ w20 by asset class sums to the whole: 215602597289 against 215602597289
- `23:51:36` in5       [('VOO', 14716, 1.401, 'etfg', None), ('SPY', 10525, 1.352, 'etfg', None), ('QQQ', 4928, 1.079, 'etfg', None), ('SOXL', 2998, 19.849, 'etfg', None), ('QQQM', 2615, 2.453, 'etfg', None), ('SGOV', 2502, 2.056, 'issuer', None)]
- `23:51:36` out5      [('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -2080, -4.472, 'issuer', None), ('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('GLD', -1206, -0.994, 'etfg', None), ('BNDX', -949, -1.108, 'etfg', None), ('IQMM', -840, -4.667, 'issuer', None)]
- `23:51:36` in5_pct   [('ENHV', 687, 95.747, 'etfg', None), ('SVIX', 274, 54.3, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 33.756, 'etfg', None), ('AGGM', 50, 27.645, 'etfg', None), ('KRE', 960, 23.621, 'etfg', None), ('XRT', 229, 23.468, 'etfg', None)]
- `23:51:36` out5_pct  [('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -441, -71.14, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 'etfg', None), ('VXX', -164, -37.014, 'etfg', None), ('AAAA', -106, -35.817, 'etfg', None)]
- `23:51:36` the largest funds: [('VOO', 'Vanguard S&P 500 ETF', 'Vanguard', 1050, 'etfg', '2026-11-27'), ('IVV', 'iShares Core S&P 500 ETF', 'iShares', 847, 'issuer', '2026-11-27'), ('SPY', 'SPDR S&P 500 ETF Trust', 'SSgA', 779, 'etfg', '2026-11-27'), ('VTI', 'Vanguard Total Stock Market ETF', 'Vanguard', 673, 'etfg', '2026-11-27'), ('QQQ', 'Invesco QQQ', 'Invesco', 457, 'etfg', '2026-11-27'), ('VEA', 'Vanguard FTSE Developed Markets ET', 'Vanguard', 222, 'etfg', '2026-11-27'), ('VUG', 'Vanguard Growth ETF', 'Vanguard', 212, 'etfg', '2026-11-27'), ('VTV', 'Vanguard Value ETF', 'Vanguard', 193, 'etfg', '2026-11-27'), ('IEFA', 'iShares Core MSCI EAFE ETF', 'iShares', 185, 'issuer', '2026-11-27'), ('SPYM', 'State Street SPDR Portfolio S&P 50', 'SSgA', 182, 'etfg', '2026-11-27'), ('BND', 'Vanguard Total Bond Market ETF', 'Vanguard', 167, 'etfg', '2026-11-27'), ('VXUS', 'Vanguard Total International Stock', 'Vanguard', 157, 'etfg', '2026-11-27'), ('IEMG', 'iShares Core MSCI Emerging Markets', 'iShares', 139, 'issuer', '2026-11-27'), ('AGG', 'iShares Core U.S. Aggregate Bond E', 'iShares', 139, 'issuer', '2026-11-27'), ('VGT', 'Vanguard Information Technology ET', 'Vanguard', 132, 'etfg', '2026-11-27'), ('SCHD', 'Schwab US Dividend Equity ETF', 'Charles Schwab', 124, 'etfg', '2026-11-27'), ('SGOV', 'iShares 0-3 Month Treasury Bond ET', 'iShares', 122, 'issuer', '2026-11-27'), ('IJH', 'iShares Core S&P Mid-Cap ETF', 'iShares', 121, 'issuer', '2026-11-27'), ('GLD', 'SPDR Gold Shares', 'SSgA', 120, 'etfg', '2026-11-27'), ('VIG', 'Vanguard Dividend Appreciation ETF', 'Vanguard', 116, 'etfg', '2026-11-27'), ('VWO', 'Vanguard FTSE Emerging Markets ETF', 'Vanguard', 115, 'etfg', '2026-11-27'), ('IWF', 'iShares Russell 1000 Growth ETF', 'iShares', 113, 'issuer', '2026-11-27'), ('XLK', 'Technology Select Sector SPDR Fund', 'SSgA', 109, 'etfg', '2026-11-27'), ('QQQM', 'Invesco NASDAQ 100 ETF', 'Invesco', 107, 'etfg', '2026-11-27'), ('VO', 'Vanguard Mid-Cap ETF', 'Vanguard', 106, 'etfg', '2026-11-27'), ('RSP', 'Invesco S&P 500 Equal Weight ETF', 'Invesco', 104, 'etfg', '2026-11-27'), ('IJR', 'iShares Core S&P Small-Cap ETF', 'iShares', 104, 'issuer', '2026-11-27'), ('ITOT', 'iShares Core S&P Total U.S. Stock ', 'iShares', 94, 'issuer', '2026-11-27'), ('BNDX', 'Vanguard Total International Bond ', 'Vanguard', 85, 'etfg', '2026-11-27'), ('IWD', 'iShares Russell 1000 Value ETF', 'iShares', 84, 'issuer', '2026-11-27'), ('VT', 'Vanguard Total World Stock ETF', 'Vanguard', 82, 'etfg', '2026-11-27'), ('VYM', 'Vanguard High Dividend Yield ETF', 'Vanguard', 82, 'etfg', '2026-11-27'), ('VB', 'Vanguard Small-Cap ETF', 'Vanguard', 78, 'etfg', '2026-11-27'), ('IWM', 'iShares Russell 2000 ETF', 'iShares', 76, 'issuer', '2026-11-27'), ('EFA', 'iShares MSCI EAFE ETF', 'iShares', 75, 'issuer', '2026-11-27'), ('SCHX', 'Schwab US Large-Cap ETF', 'Charles Schwab', 72, 'etfg', '2026-11-27'), ('IVW', 'iShares S&P 500 Growth ETF', 'iShares', 70, 'issuer', '2026-11-27'), ('VCIT', 'Vanguard Intermediate-Term Corpora', 'Vanguard', 69, 'etfg', '2026-11-27'), ('VEU', 'Vanguard FTSE All-World ex-US ETF', 'Vanguard', 65, 'etfg', '2026-11-27'), ('SCHF', 'Schwab International Equity ETF', 'Charles Schwab', 65, 'etfg', '2026-11-27')]
- `23:51:36` ✅ no mutual fund's share class is among the funds (0 found); left out 10
- `23:51:36` ✅ estimated from FMP's file: 76 funds, $38.0bn (under 2% of the whole); 1529 tickers that no longer trade left out; none of the forty largest is an estimate; 0 tickers are not a ticker
- `23:51:36` most owned by funds: [('CNR', 40.95, 130), ('OFG', 40.45, 139), ('DXC', 39.85, 130), ('ATEN', 37.97, 131), ('WKC', 37.73, 132), ('GBX', 36.11, 112), ('UNFI', 36.09, 135), ('YELP', 36.08, 144), ('TRN', 35.99, 128), ('WERN', 35.76, 124)]
- `23:51:36` ✅ the stock most owned by funds is owned 40.95%; 59154 lines told apart from the US stock whose ticker they carry; no share class on a look-through board
- `23:51:36` holdings by source: {'FMP holdings file': 4193, 'none': 115, 'Direxion daily file': 138, 'Innovator holdings file': 179, 'iShares fund download': 243, 'Global X full holdings file': 116, 'ProShares daily holdings file': 160, 'First Trust holdings page': 331, 'VanEck holdings workbook': 92, 'KraneShares holdings file': 26, 'YieldMax holdings file': 62, 'State Street daily holdings workbook': 185, 'ARK daily holdings file': 8, 'Vanguard holdings service (month-end)': 114}
- `23:51:36` SPY: source etfg, as of 2026-11-27, 41 days, 1d 1828 5d 10525 20d 10728 60d None ($m), holdings 505 from State Street daily holdings workbook
- `23:51:37` IVV: source issuer, as of 2026-11-27, 130 days, 1d 585 5d -428 20d 8468 60d 11447 ($m), holdings 509 from iShares fund download
- `23:51:37` QQQ: source etfg, as of 2026-11-27, 41 days, 1d 254 5d 4928 20d 20356 60d None ($m), holdings 106 from FMP holdings file
- `23:51:37` TQQQ: source issuer, as of 2026-11-27, 130 days, 1d -124 5d 1170 20d 4682 60d 5747 ($m), holdings 129 from ProShares daily holdings file
- `23:51:37` SOXL: source etfg, as of 2026-11-27, 41 days, 1d 487 5d 2998 20d 6497 60d None ($m), holdings 44 from Direxion daily file
## What the institutions engine published

- `23:51:37` version 1.2.0, generated 2026-11-30T23:22:06+00:00 (0.5 h ago), 2026-09-30 against 2026-06-30; quarters on file 15; state: period 2026-09-30, unfolded False, updated 2026-11-30T23:22:06+00:00
- `23:51:37` totals {"managers": 8875, "managers_in_both": 8502, "value_usd": 74206291293868, "bought_usd": 5373327685561, "sold_usd": 4946248927578, "net_usd": 427078757990, "securities": 25389, "stocks_value_usd": 64254312235918, "etfs_value_usd": 9849838192405, "etfs_net_usd": 215550260101, "stocks_net_usd": 235750584916, "new_listings_value_usd": 108434713217, "gone_value_usd": 183322194312}
- `23:51:37` ✅ 8875 managers, 99.86% of dollars named, 15 quarters
- `23:51:37` it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is set)
- `23:51:37` ✅ the quarter published: 2026-09-30 against 2026-06-30 (the September quarter follows the first run that finds the harvest: 23:22 UTC on 2026-11-30)
## What the 13F harvest holds

- `23:51:37` manifest: generated 2026-11-30T09:23:23+00:00 (14.5 h ago), first day 2026-09-01 after 01jun2026-31aug2026_form13f.zip; 9804 filings in the index, 9804 read, 4230229 rows, 0 left; read in its last run 0 (0 rows); not read {}; throttled False; 1.6 s
- `23:51:37` by quarter: {'2026-09-30': {'filings': 8991, 'filers': 8875}, '2026-06-30': {'filings': 192, 'filers': 180}, '2026-03-31': {'filings': 102, 'filers': 94}, '2025-12-31': {'filings': 83, 'filers': 80}, '2025-09-30': {'filings': 52, 'filers': 50}, '2025-06-30': {'filings': 41, 'filers': 40}, '2025-03-31': {'filings': 42, 'filers': 41}, '2024-12-31': {'filings': 40, 'filers': 36}}; newest filing day 2026-11-27; by filing day {'2026-11-27': 19, '2026-11-25': 16, '2026-11-24': 13, '2026-11-23': 7, '2026-11-20': 16, '2026-11-19': 33}
- `23:51:37` ✅ the harvest is less than a day old, nothing waits beyond a day's filings, the SEC did not refuse it
- `23:51:37` ✅ sec-datasets/harvest13f/harvest-2026-09-01.zip (104.3 MB, written 11-30 06:01) is the file the bank's state names
- `23:51:37` ✅ the September quarter: 8875 managers' reports
- `23:51:37` ✅ the four engines are as they should be

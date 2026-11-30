# 7082 - the Institutional money engines' own runs, 2026-11-30T15:04+00:00 (read-only)

**Status:** success  
**Duration:** 16.4s  
**Finished:** 2026-11-30T15:04:39+00:00  

## Data

| 13f_harvest_own_runs | etf_bank_own_runs | etf_universe_own_runs | failed_checks | institutions_own_runs |
|---|---|---|---|---|
| 1 | 1 | 1 | 0 | 0 |

## Log
## justhodl-13f-harvest

- `15:04:23` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:48:04, 1536 MB, 900 s)
- `15:04:24` ✅ justhodl-13f-harvest-daily: cron(23 9 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `15:04:26` every run since first light (ended, seconds, memory): [('11-30 06:06:52', 2.1, '211 of 1536 MB'), ('11-30 09:23:23', 1.7, '211 of 1536 MB')]
- `15:04:26` ✅ since first light: 1 runs of its own, all on its schedule at 09:23 UTC, one a day (1 were due): {'2026-11-30': 1}
- `15:04:26` ✅ its own runs fit: [(1.7, 211)]
- `15:04:26` ✅ no error, timeout or memory failure in its log: []
- `15:04:26` all its runs so far: 6 GB-seconds, about $0.0001 of Lambda time; a run a day at this size is about $0.00 a month
## justhodl-etf-bank

- `15:04:26` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T14:59:42, 1536 MB, 900 s)
- `15:04:26` ✅ justhodl-etf-bank-daily: cron(40 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `15:04:30` every run since first light (ended, seconds, memory): [('11-30 05:00:55', 392.4, '950 of 1536 MB'), ('11-30 11:45:42', 312.6, '949 of 1536 MB')]
- `15:04:30` ✅ since first light: 1 runs of its own, all on its schedule at 11:40 UTC, one a day (1 were due): {'2026-11-30': 1}
- `15:04:30` ✅ its own runs fit: [(312.6, 949)]
- `15:04:30` ✅ no error, timeout or memory failure in its log: []
- `15:04:30` all its runs so far: 1058 GB-seconds, about $0.0176 of Lambda time; a run a day at this size is about $0.23 a month
## justhodl-etf-universe

- `15:04:30` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T15:00:13, 3008 MB, 900 s)
- `15:04:30` ✅ justhodl-etf-universe-daily: cron(12 12 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `15:04:34` every run since first light (ended, seconds, memory): [('11-30 05:24:30', 176.9, '1599 of 3008 MB'), ('11-30 12:13:35', 78.2, '1723 of 3008 MB'), ('11-30 13:27:41', 92.2, '1719 of 3008 MB'), ('11-30 14:00:45', 79.2, '1699 of 3008 MB'), ('11-30 15:02:52', 94.6, '1695 of 3008 MB')]
- `15:04:34` started by hand after first light, disclosed (not its own): [('11-30 13:27:41', 92.2), ('11-30 14:00:45', 79.2), ('11-30 15:02:52', 94.6)]
- `15:04:34` ✅ since first light: 1 runs of its own, all on its schedule at 12:12 UTC, one a day (1 were due): {'2026-11-30': 1}
- `15:04:34` ✅ its own runs fit: [(78.2, 1723)]
- `15:04:34` ✅ no error, timeout or memory failure in its log: []
- `15:04:34` all its runs so far: 1531 GB-seconds, about $0.0255 of Lambda time; a run a day at this size is about $0.14 a month
## justhodl-institutions

- `15:04:34` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:42:39, 6144 MB, 900 s)
- `15:04:34` ✅ justhodl-institutions-daily: cron(22 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `15:04:37` every run since first light (ended, seconds, memory): [('11-30 04:28:12', 318.1, '2840 of 3008 MB')]
- `15:04:37` its first own run is due 2026-11-30 23:22 UTC: nothing of its own to judge yet (the run by hand ended before 04:28:30 UTC)
- `15:04:37` ✅ no error, timeout or memory failure in its log: []
- `15:04:37` all its runs so far: 934 GB-seconds, about $0.0156 of Lambda time; a run a day at this size is about $0.47 a month
## What the ETF bank holds

- `15:04:37` manifest: version 1.0.0, generated 2026-11-30T11:45:42+00:00 (3.3 h ago), run 312.5 s, universe 7450 funds as of 2026-11-29
- `15:04:37` ✅ the bank's manifest is less than a day old
- `15:04:37` ishares   528 funds; newest day ['2026-11-27']; 243 with two days or more, 243 with 60 or more; this run: ok, 151 requests, errors {'workbook status 400': 37, 'iShares workbook sheets': 3, 'workbooks read': 110}
- `15:04:37` ✅ ishares: read, 528 funds on file
- `15:04:37` ssga      188 funds; newest day ['2026-11-27']; 185 with two days or more, 0 with 60 or more; this run: ok, 1 requests, errors {}
- `15:04:37` ✅ ssga: read, 188 funds on file
- `15:04:37` invesco   251 funds; newest day ['2026-11-27']; 0 with two days or more, 0 with 60 or more; this run: ok, 373 requests, errors {"not this fund's document": 110, 'holdings status 500': 12, 'holdings left for the next run': 108}
- `15:04:37` ✅ invesco: read, 251 funds on file
- `15:04:38` proshares 191 funds; newest day ['2026-11-27']; 191 with two days or more, 189 with 60 or more; this run: ok, 191 requests, errors {}
- `15:04:38` ✅ proshares: read, 191 funds on file
- `15:04:38` direxion  138 funds; newest day ['2026-11-30']; 138 with two days or more, 0 with 60 or more; this run: ok, 198 requests, errors {"not this fund's file": 29, 'status 403': 31}
- `15:04:38` ✅ direxion: read, 138 funds on file
- `15:04:38` fmp       7299 funds; newest day ['2026-11-29']; 0 with two days or more, 0 with 60 or more; this run: ok, 0 requests, errors {}
- `15:04:38` ✅ fmp: read, 7299 funds on file
- `15:04:38` ✅ issuers' own figures: $8.19tn in 1296 funds
- `15:04:38` iShares workbooks read so far: 243 of 528 funds (150 a run, largest first); asked and not read: 0 {}; holdings kept this run: {'direxion': 138, 'ishares': 110}
- `15:04:38` funds' holdings on file: 381
## The bank's shares against ETF Global's, on trading-day neighbours

- `15:04:39` ETF Global rows on file: 5869 funds (['2026-10.json.gz', '2026-11.json.gz']); its newest day 2026-11-27
- `15:04:39` ishares   fund-days compared 6304: equal within 0.01% on 99.3%, within 0.5% on 99.4%, a split apart on 28; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `15:04:39` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6304 fund-days
- `15:04:39` ssga      fund-days compared 371: equal within 0.01% on 68.5%, within 0.5% on 98.7%, a split apart on 0; furthest [('XLKM', '2026-11-27', 20231, 20000), ('XLKM', '2026-11-25', 20197, 20000), ('XLEM', '2026-11-27', 20172, 20000), ('XLYM', '2026-11-27', 19893, 20000)]
- `15:04:39` invesco   fund-days compared 220: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `15:04:39` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 220 fund-days
- `15:04:39` proshares fund-days compared 4060: equal within 0.01% on 91.4%, within 0.5% on 92.1%, a split apart on 223; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `15:04:39` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 97.6% of 4060 fund-days
- `15:04:39` direxion  fund-days compared 134: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `15:04:39` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 134 fund-days
## What the ETF universe published

- `15:04:39` version 1.0.4, generated 2026-11-30T15:01:17+00:00 (0.1 h ago), as of 2026-11-27, run 86.1 s
- `15:04:39` totals {"funds": 5962, "current": 5826, "aum": 15757880993122, "w1": 11298002060, "w5": 63586929207, "w20": 215257812094, "in5": 1649, "out5": 1388}
- `15:04:39` sources {"funds": {"etfg": 5452, "issuer": 434, "fmp": 76}, "aum_usd": {"etfg": 11244258982341, "issuer": 4475644118433, "fmp": 37977892348}, "holdings": {"FMP holdings file": 5466, "none": 115, "Direxion daily file": 138, "iShares fund download": 243}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 104, "round_trips_netted": 91, "mutual_fund_share_classes_left_out": 48, "not_trading_left_out": 1529, "assets_taken_from_holdings": 3, "lines_not_the_us_security": {"FMP holdings file": 2046, "iShares fund download": 48430}, "us_exchanges": ["bats", "cboe bzx", "iex", "nasdaq", "new york stock exchange inc.", "nyse", "nyse american", "nyse arca", "nyse mkt llc", "txe"]}
- `15:04:39` ledgers it read were written: {'ishares': '2026-11-30T11:45:41+00:00', 'ssga': '2026-11-30T11:40:41+00:00', 'invesco': '2026-11-30T11:41:07+00:00', 'proshares': '2026-11-30T11:40:43+00:00', 'direxion': '2026-11-30T11:40:58+00:00', 'fmp': '2026-11-30T11:40:58+00:00'}
- `15:04:39` ✅ the universe's headline is less than a day old
- `15:04:39` ✅ 5962 funds, 5826 current; 434 from their issuers' own figures, 5452 from ETF Global, 76 estimated
- `15:04:39` ✅ aum by asset class sums to the whole: 15757880993122 against 15757880993122
- `15:04:39` ✅ w1 by asset class sums to the whole: 11298002060 against 11298002060
- `15:04:39` ✅ w5 by asset class sums to the whole: 63586929207 against 63586929207
- `15:04:39` ✅ w20 by asset class sums to the whole: 215257812094 against 215257812094
- `15:04:39` in5       [('VOO', 14423, 1.396, 'etfg', None), ('SPY', 10525, 1.352, 'etfg', None), ('QQQ', 5752, 1.26, 'etfg', None), ('SOXL', 2998, 19.849, 'etfg', None), ('QQQM', 2857, 2.687, 'etfg', None), ('SGOV', 2502, 2.056, 'issuer', None)]
- `15:04:39` out5      [('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -2080, -4.472, 'issuer', None), ('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('GLD', -1206, -0.994, 'etfg', None), ('IQMM', -840, -4.667, 'issuer', None), ('XLV', -831, -1.719, 'etfg', None)]
- `15:04:39` in5_pct   [('ENHV', 687, 95.747, 'etfg', None), ('SVIX', 261, 58.772, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 34.578, 'etfg', None), ('AGGM', 50, 27.645, 'etfg', None), ('FXN', 316, 26.842, 'etfg', 'Nov 16 a day set aside'), ('KRE', 960, 23.621, 'etfg', None)]
- `15:04:39` out5_pct  [('ALAI', -1591, -75.204, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2442, -74.186, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -441, -71.14, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 'etfg', None), ('VXX', -164, -37.014, 'etfg', None), ('GCOR', -282, -33.139, 'etfg', None)]
- `15:04:39` the largest funds: [('VOO', 'Vanguard S&P 500 ETF', 'Vanguard', 1033, 'etfg', '2026-11-25'), ('IVV', 'iShares Core S&P 500 ETF', 'iShares', 847, 'issuer', '2026-11-27'), ('SPY', 'SPDR S&P 500 ETF Trust', 'SSgA', 779, 'etfg', '2026-11-27'), ('VTI', 'Vanguard Total Stock Market ETF', 'Vanguard', 662, 'etfg', '2026-11-25'), ('QQQ', 'Invesco QQQ', 'Invesco', 456, 'etfg', '2026-11-27'), ('VEA', 'Vanguard FTSE Developed Markets ET', 'Vanguard', 218, 'etfg', '2026-11-25'), ('VUG', 'Vanguard Growth ETF', 'Vanguard', 208, 'etfg', '2026-11-25'), ('VTV', 'Vanguard Value ETF', 'Vanguard', 190, 'etfg', '2026-11-25'), ('IEFA', 'iShares Core MSCI EAFE ETF', 'iShares', 185, 'issuer', '2026-11-27'), ('SPYM', 'State Street SPDR Portfolio S&P 50', 'SSgA', 182, 'etfg', '2026-11-27'), ('BND', 'Vanguard Total Bond Market ETF', 'Vanguard', 168, 'etfg', '2026-11-25'), ('VXUS', 'Vanguard Total International Stock', 'Vanguard', 154, 'etfg', '2026-11-25'), ('IEMG', 'iShares Core MSCI Emerging Markets', 'iShares', 139, 'issuer', '2026-11-27'), ('AGG', 'iShares Core U.S. Aggregate Bond E', 'iShares', 139, 'issuer', '2026-11-27'), ('VGT', 'Vanguard Information Technology ET', 'Vanguard', 128, 'etfg', '2026-11-25'), ('SCHD', 'Schwab US Dividend Equity ETF', 'Charles Schwab', 124, 'etfg', '2026-11-27'), ('SGOV', 'iShares 0-3 Month Treasury Bond ET', 'iShares', 122, 'issuer', '2026-11-27'), ('IJH', 'iShares Core S&P Mid-Cap ETF', 'iShares', 121, 'issuer', '2026-11-27'), ('GLD', 'SPDR Gold Shares', 'SSgA', 120, 'etfg', '2026-11-27'), ('VIG', 'Vanguard Dividend Appreciation ETF', 'Vanguard', 114, 'etfg', '2026-11-25'), ('IWF', 'iShares Russell 1000 Growth ETF', 'iShares', 113, 'issuer', '2026-11-27'), ('VWO', 'Vanguard FTSE Emerging Markets ETF', 'Vanguard', 112, 'etfg', '2026-11-25'), ('XLK', 'Technology Select Sector SPDR Fund', 'SSgA', 109, 'etfg', '2026-11-27'), ('QQQM', 'Invesco NASDAQ 100 ETF', 'Invesco', 106, 'etfg', '2026-11-27'), ('VO', 'Vanguard Mid-Cap ETF', 'Vanguard', 104, 'etfg', '2026-11-25'), ('IJR', 'iShares Core S&P Small-Cap ETF', 'iShares', 104, 'issuer', '2026-11-27'), ('RSP', 'Invesco S&P 500 Equal Weight ETF', 'Invesco', 104, 'etfg', '2026-11-27'), ('ITOT', 'iShares Core S&P Total U.S. Stock ', 'iShares', 94, 'issuer', '2026-11-27'), ('BNDX', 'Vanguard Total International Bond ', 'Vanguard', 85, 'etfg', '2026-11-25'), ('IWD', 'iShares Russell 1000 Value ETF', 'iShares', 84, 'issuer', '2026-11-27'), ('VYM', 'Vanguard High Dividend Yield ETF', 'Vanguard', 81, 'etfg', '2026-11-25'), ('VT', 'Vanguard Total World Stock ETF', 'Vanguard', 81, 'etfg', '2026-11-25'), ('VB', 'Vanguard Small-Cap ETF', 'Vanguard', 77, 'etfg', '2026-11-25'), ('IWM', 'iShares Russell 2000 ETF', 'iShares', 76, 'issuer', '2026-11-27'), ('EFA', 'iShares MSCI EAFE ETF', 'iShares', 75, 'issuer', '2026-11-27'), ('SCHX', 'Schwab US Large-Cap ETF', 'Charles Schwab', 72, 'etfg', '2026-11-27'), ('IVW', 'iShares S&P 500 Growth ETF', 'iShares', 70, 'issuer', '2026-11-27'), ('VCIT', 'Vanguard Intermediate-Term Corpora', 'Vanguard', 69, 'etfg', '2026-11-25'), ('SCHF', 'Schwab International Equity ETF', 'Charles Schwab', 65, 'etfg', '2026-11-27'), ('VEU', 'Vanguard FTSE All-World ex-US ETF', 'Vanguard', 64, 'etfg', '2026-11-25')]
- `15:04:39` ✅ no mutual fund's share class is among the funds (0 found); left out 48
- `15:04:39` ✅ estimated from FMP's file: 76 funds, $38.0bn (under 2% of the whole); 1529 tickers that no longer trade left out; none of the forty largest is an estimate; 0 tickers are not a ticker
- `15:04:39` most owned by funds: [('OFG', 44.97, 139), ('DXC', 44.89, 131), ('VMRK', 44.83, 191), ('WKC', 42.46, 132), ('ATEN', 41.02, 131), ('GBX', 40.71, 113), ('TRN', 40.66, 129), ('UNFI', 40.53, 135), ('WERN', 40.35, 124), ('YELP', 40.28, 144)]
- `15:04:39` ✅ the stock most owned by funds is owned 44.97%; 50476 lines told apart from the US stock whose ticker they carry; no share class on a look-through board
- `15:04:39` holdings by source: {'FMP holdings file': 5466, 'none': 115, 'Direxion daily file': 138, 'iShares fund download': 243}
- `15:04:39` SPY: source etfg, as of 2026-11-27, 41 days, 1d 1828 5d 10525 20d 10728 60d None ($m), holdings 505 from FMP holdings file
- `15:04:39` IVV: source issuer, as of 2026-11-27, 130 days, 1d 585 5d -428 20d 8468 60d 11447 ($m), holdings 509 from iShares fund download
- `15:04:39` QQQ: source etfg, as of 2026-11-27, 41 days, 1d 1078 5d 5752 20d 21180 60d None ($m), holdings 106 from FMP holdings file
- `15:04:39` TQQQ: source issuer, as of 2026-11-27, 130 days, 1d -124 5d 1170 20d 4682 60d 5747 ($m), holdings 129 from FMP holdings file
- `15:04:39` SOXL: source etfg, as of 2026-11-27, 41 days, 1d 487 5d 2998 20d 6497 60d None ($m), holdings 44 from Direxion daily file
## What the institutions engine published

- `15:04:39` version 1.0.0, generated 2026-11-30T04:22:55+00:00 (10.7 h ago), 2026-06-30 against 2026-03-31; quarters on file 14; state: period 2026-06-30, unfolded False, updated 2026-11-30T04:22:55+00:00
- `15:04:39` totals {"managers": 8857, "managers_in_both": 8455, "value_usd": 74969202270273, "bought_usd": 5970650307489, "sold_usd": 5241543390856, "net_usd": 729106916678, "securities": 25979, "stocks_value_usd": 65105250574219, "etfs_value_usd": 9658610542873, "etfs_net_usd": 381839902472, "stocks_net_usd": 521638160959, "new_listings_value_usd": 865201198185, "gone_value_usd": 133159246225}
- `15:04:39` ✅ 8857 managers, 99.73% of dollars named, 14 quarters
- `15:04:39` it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is set)
- `15:04:39` ✅ the quarter published: 2026-06-30 against 2026-03-31 (the September quarter follows the first run that finds the harvest: 23:22 UTC on 2026-11-30)
## What the 13F harvest holds

- `15:04:39` manifest: generated 2026-11-30T09:23:23+00:00 (5.7 h ago), first day 2026-09-01 after 01jun2026-31aug2026_form13f.zip; 9804 filings in the index, 9804 read, 4230229 rows, 0 left; read in its last run 0 (0 rows); not read {}; throttled False; 1.6 s
- `15:04:39` by quarter: {'2026-09-30': {'filings': 8991, 'filers': 8875}, '2026-06-30': {'filings': 192, 'filers': 180}, '2026-03-31': {'filings': 102, 'filers': 94}, '2025-12-31': {'filings': 83, 'filers': 80}, '2025-09-30': {'filings': 52, 'filers': 50}, '2025-06-30': {'filings': 41, 'filers': 40}, '2025-03-31': {'filings': 42, 'filers': 41}, '2024-12-31': {'filings': 40, 'filers': 36}}; newest filing day 2026-11-27; by filing day {'2026-11-27': 19, '2026-11-25': 16, '2026-11-24': 13, '2026-11-23': 7, '2026-11-20': 16, '2026-11-19': 33}
- `15:04:39` ✅ the harvest is less than a day old, nothing waits beyond a day's filings, the SEC did not refuse it
- `15:04:39` ✅ sec-datasets/harvest13f/harvest-2026-09-01.zip (104.3 MB, written 11-30 06:01) is the file the bank's state names
- `15:04:39` ✅ the September quarter: 8875 managers' reports
- `15:04:39` ✅ the four engines are as they should be

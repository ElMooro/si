# 7082 - the Institutional money engines' own runs, 2026-12-01T16:03+00:00 (read-only)

**Status:** failure  
**Duration:** 32.2s  
**Finished:** 2026-12-01T16:04:25+00:00  

## Error

```
SystemExit: 1
```

## Data

| 13f_harvest_own_runs | etf_bank_own_runs | etf_universe_own_runs | failed_checks | institutions_own_runs |
|---|---|---|---|---|
| 2 | 2 | 2 | 1 | 1 |

## Log
## justhodl-13f-harvest

- `16:03:54` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T05:48:04, 1536 MB, 900 s)
- `16:03:54` ✅ justhodl-13f-harvest-daily: cron(23 9 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:03:58` every run since first light (ended, seconds, memory): [('11-30 06:06:52', 2.1, '211 of 1536 MB'), ('11-30 09:23:23', 1.7, '211 of 1536 MB'), ('12-01 09:23:48', 26.3, '396 of 1536 MB')]
- `16:03:58` ✅ since first light: 2 runs of its own, all on its schedule at 09:23 UTC, one a day (2 were due): {'2026-11-30': 1, '2026-12-01': 1}
- `16:03:58` ✅ its own runs fit: [(1.7, 211), (26.3, 396)]
- `16:03:58` ✅ no error, timeout or memory failure in its log: []
- `16:03:58` all its runs so far: 45 GB-seconds, about $0.0008 of Lambda time; a run a day at this size is about $0.02 a month
## justhodl-etf-bank

- `16:03:59` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T21:25:59, 2048 MB, 900 s)
- `16:03:59` ✅ justhodl-etf-bank-daily: cron(40 11 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:04:05` every run since first light (ended, seconds, memory): [('11-30 05:00:55', 392.4, '950 of 1536 MB'), ('11-30 11:45:42', 312.6, '949 of 1536 MB'), ('12-01 11:49:06', 516.9, '1012 of 2048 MB')]
- `16:04:05` ✅ since first light: 2 runs of its own, all on its schedule at 11:40 UTC, one a day (2 were due): {'2026-11-30': 1, '2026-12-01': 1}
- `16:04:05` ✅ its own runs fit: [(312.6, 949), (516.9, 1012)]
- `16:04:05` ✅ no error, timeout or memory failure in its log: []
- `16:04:05` all its runs so far: 2091 GB-seconds, about $0.0349 of Lambda time; a run a day at this size is about $0.52 a month
## justhodl-etf-universe

- `16:04:06` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T21:13:29, 3008 MB, 900 s)
- `16:04:06` ✅ justhodl-etf-universe-daily: cron(12 12 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:04:14` every run since first light (ended, seconds, memory): [('11-30 05:24:30', 176.9, '1599 of 3008 MB'), ('11-30 12:13:35', 78.2, '1723 of 3008 MB'), ('11-30 13:27:41', 92.2, '1719 of 3008 MB'), ('11-30 14:00:45', 79.2, '1699 of 3008 MB'), ('11-30 15:02:52', 94.6, '1695 of 3008 MB'), ('11-30 18:38:47', 169.8, '1925 of 3008 MB'), ('12-01 12:15:07', 169.7, '2080 of 3008 MB')]
- `16:04:14` started by hand after first light, disclosed (not its own): [('11-30 13:27:41', 92.2), ('11-30 14:00:45', 79.2), ('11-30 15:02:52', 94.6), ('11-30 18:38:47', 169.8)]
- `16:04:14` ✅ since first light: 2 runs of its own, all on its schedule at 12:12 UTC, one a day (2 were due): {'2026-11-30': 1, '2026-12-01': 1}
- `16:04:14` ✅ its own runs fit: [(78.2, 1723), (169.7, 2080)]
- `16:04:14` ✅ no error, timeout or memory failure in its log: []
- `16:04:14` all its runs so far: 2528 GB-seconds, about $0.0421 of Lambda time; a run a day at this size is about $0.25 a month
## justhodl-institutions

- `16:04:15` ✗ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T16:24:19, 6144 MB, 900 s)
- `16:04:16` ✅ justhodl-institutions-daily: cron(22 23 * * ? *) ENABLED tz UTC; a failed run is retried 0 times by Lambda
- `16:04:21` every run since first light (ended, seconds, memory): [('11-30 04:28:12', 318.1, '2840 of 3008 MB'), ('11-30 23:28:00', 354.4, '2910 of 6144 MB')]
- `16:04:21` ✅ since first light: 1 runs of its own, all on its schedule at 23:22 UTC, one a day (1 were due): {'2026-11-30': 1}
- `16:04:21` ✅ its own runs fit: [(354.4, 2910)]
- `16:04:21` ✅ no error, timeout or memory failure in its log: []
- `16:04:21` all its runs so far: 3061 GB-seconds, about $0.0510 of Lambda time; a run a day at this size is about $1.06 a month
## What the ETF bank holds

- `16:04:21` manifest: version 1.1.0, generated 2026-12-01T11:49:06+00:00 (4.2 h ago), run 516.7 s, universe 7450 funds as of 2026-11-30
- `16:04:21` ✅ the bank's manifest is less than a day old
- `16:04:22` ishares   484 funds; newest day ['2026-11-30']; 484 with two days or more, 246 with 60 or more; this run: ok, 151 requests, errors {'not an ETF, left out': 44, 'not an ETF, taken out of the ledger': 44, 'workbooks read': 150}
- `16:04:22` ✅ ishares: read, 484 funds on file
- `16:04:22` ssga      188 funds; newest day ['2026-11-30']; 188 with two days or more, 180 with 60 or more; this run: ok, 189 requests, errors {'histories read': 188}
- `16:04:22` ✅ ssga: read, 188 funds on file
- `16:04:22` invesco   251 funds; newest day ['2026-11-30']; 251 with two days or more, 245 with 60 or more; this run: ok, 624 requests, errors {"not this fund's document": 110, 'histories read': 251, 'holdings status 500': 12, 'holdings left for the next run': 108}
- `16:04:22` ✅ invesco: read, 251 funds on file
- `16:04:23` proshares 191 funds; newest day ['2026-11-30']; 191 with two days or more, 189 with 60 or more; this run: ok, 191 requests, errors {}
- `16:04:23` ✅ proshares: read, 191 funds on file
- `16:04:23` direxion  138 funds; newest day ['2026-11-30']; 138 with two days or more, 0 with 60 or more; this run: ok, 198 requests, errors {"not this fund's file": 167, 'status 403': 31}
- `16:04:23` ✅ direxion: read, 138 funds on file
- `16:04:23` fmp       7299 funds; newest day ['2026-11-30']; 873 with two days or more, 0 with 60 or more; this run: ok, 0 requests, errors {}
- `16:04:23` ✅ fmp: read, 7299 funds on file
- `16:04:23` ✅ issuers' own figures: $7.75tn in 1252 funds
- `16:04:23` iShares workbooks read so far: 150 of 484 funds (150 a run, largest first); asked and not read: 0 {}; holdings kept this run: {'ishares': 147}
- `16:04:23` funds' holdings on file: 381
## The bank's shares against ETF Global's, on trading-day neighbours

- `16:04:24` ETF Global rows on file: 5869 funds (['2026-10.json.gz', '2026-11.json.gz']); its newest day 2026-11-27
- `16:04:24` ishares   fund-days compared 6130: equal within 0.01% on 99.4%, within 0.5% on 99.5%, a split apart on 22; furthest [('SOXX', '2026-10-30', 277800000, 94750000), ('SOXX', '2026-10-29', 276450000, 92600000), ('ITA', '2026-11-03', 173250000, 57200000), ('SOXX', '2026-11-04', 283200000, 286800000)]
- `16:04:24` ✅ ishares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 99.9% of 6130 fund-days
- `16:04:24` ssga      fund-days compared 4495: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `16:04:24` invesco   fund-days compared 5980: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `16:04:24` ✅ invesco: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 5980 fund-days
- `16:04:24` proshares fund-days compared 4046: equal within 0.01% on 92.5%, within 0.5% on 93.1%, a split apart on 209; furthest [('EET', '2026-11-05', 1020000, 340000), ('EET', '2026-11-04', 1020000, 350000), ('EET', '2026-11-12', 990000, 340000), ('EET', '2026-11-16', 960000, 320000)]
- `16:04:24` ✅ proshares: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 98.2% of 4046 fund-days
- `16:04:24` direxion  fund-days compared 136: equal within 0.01% on 100.0%, within 0.5% on 100.0%, a split apart on 0; furthest []
- `16:04:24` ✅ direxion: the issuer's shares and ETF Global's agree within 0.5% (or differ by a split) on 100.0% of 136 fund-days
## What the ETF universe published

- `16:04:24` version 1.2.0, generated 2026-12-01T12:12:17+00:00 (3.9 h ago), as of 2026-11-30, run 140.1 s
- `16:04:24` totals {"funds": 5962, "current": 5825, "aum": 15887762836518, "w1": 11967582920, "w5": 67161692168, "w20": 218586046596, "in5": 1688, "out5": 1372}
- `16:04:24` sources {"funds": {"etfg": 5015, "issuer": 871, "copy": 17, "fmp": 59}, "aum_usd": {"etfg": 8209780786066, "issuer": 7639975812133, "copy": 3198481886, "fmp": 34807756433}, "holdings": {"FMP holdings file": 4193, "none": 115, "Direxion daily file": 138, "Innovator holdings file": 179, "iShares fund download": 243, "Global X full holdings file": 116, "ProShares daily holdings file": 160, "First Trust holdings page": 331, "VanEck holdings workbook": 92, "KraneShares holdings file": 26, "YieldMax holdings file": 62, "State Street daily holdings workbook": 185, "ARK daily holdings file": 8, "Vanguard holdings service (month-end)": 114}, "funds_in_both_issuer_and_etf_global": 1235, "splits_taken_out": 17, "days_set_aside": 109, "round_trips_netted": 166, "mutual_fund_share_classes_left_out": 10, "not_trading_left_out": 1529, "assets_taken_from_holdings": 3, "whole_fund_files_scaled_to_the_etf": 72, "lines_not_the_us_security": {"Innovator holdings file": 88, "FMP holdings file": 1930, "iShares fund download": 48613, "ProShares daily holdings file": 129, "Global X full holdings file": 298, "ARK daily holdings file": 17, "First Trust holdings page": 219, "VanEck holdings workbook": 58, "State Street daily holdings workbook": 3814, "Vanguard holdings service (month-end)": 4012, "KraneShares holdings file": 45, "YieldMax holdings file": 32}, "us_exchanges": ["bats", "cboe bzx", "iex", "nasdaq", "new york stock exchange inc.", "nyse", "nyse american", "nyse arca", "nyse mkt llc", "txe"]}
- `16:04:24` ledgers it read were written: {'ishares': '2026-12-01T11:49:06+00:00', 'ssga': '2026-12-01T11:41:13+00:00', 'invesco': '2026-12-01T11:42:25+00:00', 'proshares': '2026-12-01T11:41:16+00:00', 'direxion': '2026-12-01T11:41:19+00:00', 'fmp': '2026-12-01T11:41:19+00:00', 'copy': '2026-12-01T12:00:06+00:00'}
- `16:04:24` ✅ the universe's headline is less than a day old
- `16:04:24` ✅ 5962 funds, 5825 current; 871 from their issuers' own figures, 5015 from ETF Global, 59 estimated
- `16:04:24` ✅ aum by asset class sums to the whole: 15887762836518 against 15887762836518
- `16:04:24` ✅ w1 by asset class sums to the whole: 11967582920 against 11967582920
- `16:04:24` ✅ w5 by asset class sums to the whole: 67161692168 against 67161692168
- `16:04:24` ✅ w20 by asset class sums to the whole: 218586046596 against 218586046596
- `16:04:24` in5       [('VOO', 14716, 1.401, 'etfg', None), ('SPY', 10789, 1.377, 'issuer', None), ('QQQ', 4961, 1.073, 'issuer', None), ('SOXX', 3529, 9.28, 'issuer', None), ('SOXL', 2998, 19.849, 'etfg', None), ('QQQM', 2671, 2.474, 'issuer', None)]
- `16:04:24` out5      [('CNEQ', -2433, -73.387, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -1889, -4.221, 'issuer', None), ('ALAI', -1589, -74.537, 'etfg', 'Nov 20 created and redeemed again'), ('BNDX', -949, -1.108, 'etfg', None), ('XLV', -837, -1.736, 'issuer', None), ('DRAM', -834, -6.344, 'etfg', None)]
- `16:04:24` in5_pct   [('ENHV', 687, 95.747, 'etfg', None), ('SVIX', 274, 54.3, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 33.756, 'etfg', None), ('UVXY', 44, 33.129, 'issuer', None), ('AGGM', 50, 27.645, 'etfg', None), ('XRT', 236, 24.622, 'issuer', None)]
- `16:04:24` out5_pct  [('ALAI', -1589, -74.537, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2433, -73.387, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -437, -69.878, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 'etfg', None), ('VXX', -164, -37.014, 'etfg', None), ('AAAA', -106, -35.817, 'etfg', None)]
- `16:04:24` the largest funds: [('VOO', 'Vanguard S&P 500 ETF', 'Vanguard', 1050, 'etfg', '2026-11-27'), ('IVV', 'iShares Core S&P 500 ETF', 'iShares', 853, 'issuer', '2026-11-30'), ('SPY', 'SPDR S&P 500 ETF Trust', 'SSgA', 784, 'issuer', '2026-11-30'), ('VTI', 'Vanguard Total Stock Market ETF', 'Vanguard', 673, 'etfg', '2026-11-27'), ('QQQ', 'Invesco QQQ', 'Invesco', 462, 'issuer', '2026-11-30'), ('VEA', 'Vanguard FTSE Developed Markets ET', 'Vanguard', 222, 'etfg', '2026-11-27'), ('VUG', 'Vanguard Growth ETF', 'Vanguard', 212, 'etfg', '2026-11-27'), ('VTV', 'Vanguard Value ETF', 'Vanguard', 193, 'etfg', '2026-11-27'), ('IEFA', 'iShares Core MSCI EAFE ETF', 'iShares', 185, 'issuer', '2026-11-30'), ('SPYM', 'State Street SPDR Portfolio S&P 50', 'SSgA', 183, 'issuer', '2026-11-30'), ('BND', 'Vanguard Total Bond Market ETF', 'Vanguard', 167, 'etfg', '2026-11-27'), ('VXUS', 'Vanguard Total International Stock', 'Vanguard', 157, 'etfg', '2026-11-27'), ('IEMG', 'iShares Core MSCI Emerging Markets', 'iShares', 144, 'issuer', '2026-11-30'), ('AGG', 'iShares Core U.S. Aggregate Bond E', 'iShares', 139, 'issuer', '2026-11-30'), ('VGT', 'Vanguard Information Technology ET', 'Vanguard', 132, 'etfg', '2026-11-27'), ('SCHD', 'Schwab US Dividend Equity ETF', 'Charles Schwab', 124, 'etfg', '2026-11-27'), ('SGOV', 'iShares 0-3 Month Treasury Bond ET', 'iShares', 121, 'issuer', '2026-11-30'), ('IJH', 'iShares Core S&P Mid-Cap ETF', 'iShares', 121, 'issuer', '2026-11-30'), ('GLD', 'SPDR Gold Shares', 'SSgA', 121, 'issuer', '2026-11-30'), ('VIG', 'Vanguard Dividend Appreciation ETF', 'Vanguard', 116, 'etfg', '2026-11-27'), ('IWF', 'iShares Russell 1000 Growth ETF', 'iShares', 115, 'issuer', '2026-11-30'), ('VWO', 'Vanguard FTSE Emerging Markets ETF', 'Vanguard', 115, 'etfg', '2026-11-27'), ('XLK', 'Technology Select Sector SPDR Fund', 'SSgA', 110, 'issuer', '2026-11-30'), ('QQQM', 'Invesco NASDAQ 100 ETF', 'Invesco', 108, 'issuer', '2026-11-30'), ('VO', 'Vanguard Mid-Cap ETF', 'Vanguard', 106, 'etfg', '2026-11-27'), ('RSP', 'Invesco S&P 500 Equal Weight ETF', 'Invesco', 104, 'issuer', '2026-11-30'), ('IJR', 'iShares Core S&P Small-Cap ETF', 'iShares', 104, 'issuer', '2026-11-30'), ('ITOT', 'iShares Core S&P Total U.S. Stock ', 'iShares', 94, 'issuer', '2026-11-30'), ('BNDX', 'Vanguard Total International Bond ', 'Vanguard', 85, 'etfg', '2026-11-27'), ('IWD', 'iShares Russell 1000 Value ETF', 'iShares', 83, 'issuer', '2026-11-30'), ('VT', 'Vanguard Total World Stock ETF', 'Vanguard', 82, 'etfg', '2026-11-27'), ('VYM', 'Vanguard High Dividend Yield ETF', 'Vanguard', 82, 'etfg', '2026-11-27'), ('VB', 'Vanguard Small-Cap ETF', 'Vanguard', 78, 'etfg', '2026-11-27'), ('IWM', 'iShares Russell 2000 ETF', 'iShares', 76, 'issuer', '2026-11-30'), ('EFA', 'iShares MSCI EAFE ETF', 'iShares', 75, 'issuer', '2026-11-30'), ('SCHX', 'Schwab US Large-Cap ETF', 'Charles Schwab', 72, 'etfg', '2026-11-27'), ('IVW', 'iShares S&P 500 Growth ETF', 'iShares', 71, 'issuer', '2026-11-30'), ('VCIT', 'Vanguard Intermediate-Term Corpora', 'Vanguard', 69, 'etfg', '2026-11-27'), ('VEU', 'Vanguard FTSE All-World ex-US ETF', 'Vanguard', 65, 'etfg', '2026-11-27'), ('SCHF', 'Schwab International Equity ETF', 'Charles Schwab', 65, 'etfg', '2026-11-27')]
- `16:04:24` ✅ no mutual fund's share class is among the funds (0 found); left out 10
- `16:04:24` ✅ estimated from FMP's file: 59 funds, $34.8bn (under 2% of the whole); 1529 tickers that no longer trade left out; none of the forty largest is an estimate; 0 tickers are not a ticker
- `16:04:24` most owned by funds: [('CNR', 40.93, 130), ('OFG', 40.45, 139), ('DXC', 39.8, 130), ('ATEN', 37.98, 131), ('WKC', 37.69, 132), ('GBX', 36.08, 112), ('UNFI', 36.05, 135), ('YELP', 36.05, 144), ('TRN', 35.94, 128), ('WERN', 35.71, 124)]
- `16:04:24` ✅ the stock most owned by funds is owned 40.93%; 59255 lines told apart from the US stock whose ticker they carry; no share class on a look-through board
- `16:04:24` holdings by source: {'FMP holdings file': 4193, 'none': 115, 'Direxion daily file': 138, 'Innovator holdings file': 179, 'iShares fund download': 243, 'Global X full holdings file': 116, 'ProShares daily holdings file': 160, 'First Trust holdings page': 331, 'VanEck holdings workbook': 92, 'KraneShares holdings file': 26, 'YieldMax holdings file': 62, 'State Street daily holdings workbook': 185, 'ARK daily holdings file': 8, 'Vanguard holdings service (month-end)': 114}
- `16:04:24` SPY: source issuer, as of 2026-11-30, 130 days, 1d 1869 5d 10789 20d 11281 60d 9613 ($m), holdings 505 from State Street daily holdings workbook
- `16:04:24` IVV: source issuer, as of 2026-11-30, 130 days, 1d 589 5d -635 20d 9626 60d 21863 ($m), holdings 509 from iShares fund download
- `16:04:24` QQQ: source issuer, as of 2026-11-30, 130 days, 1d 263 5d 4961 20d 20369 60d 13003 ($m), holdings 106 from FMP holdings file
- `16:04:24` TQQQ: source issuer, as of 2026-11-30, 130 days, 1d 48 5d 378 20d 3841 60d 6044 ($m), holdings 128 from ProShares daily holdings file
- `16:04:25` SOXL: source etfg, as of 2026-11-27, 41 days, 1d 487 5d 2998 20d 6497 60d None ($m), holdings 44 from Direxion daily file
## What the institutions engine published

- `16:04:25` version 1.2.0, generated 2026-11-30T23:22:06+00:00 (16.7 h ago), 2026-09-30 against 2026-06-30; quarters on file 15; state: period 2026-09-30, unfolded False, updated 2026-11-30T23:22:06+00:00
- `16:04:25` totals {"managers": 8875, "managers_in_both": 8502, "value_usd": 74206291293868, "bought_usd": 5373327685561, "sold_usd": 4946248927578, "net_usd": 427078757990, "securities": 25389, "stocks_value_usd": 64254312235918, "etfs_value_usd": 9849838192405, "etfs_net_usd": 215550260101, "stocks_net_usd": 235750584916, "new_listings_value_usd": 108434713217, "gone_value_usd": 183322194312}
- `16:04:25` ✅ 8875 managers, 99.86% of dollars named, 15 quarters
- `16:04:25` it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is set)
- `16:04:25` ✅ the quarter published: 2026-09-30 against 2026-06-30 (the September quarter follows the first run that finds the harvest: 23:22 UTC on 2026-11-30)
## What the 13F harvest holds

- `16:04:25` manifest: generated 2026-12-01T09:23:25+00:00 (6.7 h ago), first day 2026-09-01 after 01jun2026-31aug2026_form13f.zip; 9819 filings in the index, 9819 read, 4234472 rows, 0 left; read in its last run 15 (4243 rows); not read {}; throttled False; 26.2 s
- `16:04:25` by quarter: {'2026-09-30': {'filings': 8998, 'filers': 8881}, '2026-06-30': {'filings': 193, 'filers': 181}, '2026-03-31': {'filings': 104, 'filers': 96}, '2025-12-31': {'filings': 84, 'filers': 81}, '2025-09-30': {'filings': 53, 'filers': 51}, '2025-06-30': {'filings': 42, 'filers': 41}, '2025-03-31': {'filings': 43, 'filers': 42}, '2024-12-31': {'filings': 41, 'filers': 37}}; newest filing day 2026-11-30; by filing day {'2026-11-30': 15, '2026-11-27': 19, '2026-11-25': 16, '2026-11-24': 13, '2026-11-23': 7, '2026-11-20': 16}
- `16:04:25` ✅ the harvest is less than a day old, nothing waits beyond a day's filings, the SEC did not refuse it
- `16:04:25` ✅ sec-datasets/harvest13f/harvest-2026-09-01.zip (104.4 MB, written 12-01 09:23) is the file the bank's state names
- `16:04:25` ✅ the September quarter: 8881 managers' reports

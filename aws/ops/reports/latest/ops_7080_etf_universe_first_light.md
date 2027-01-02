# 7080 - the ETF universe (every fund's flows and holdings): first light, 2026-11-30T05:21+00:00

**Status:** success  
**Duration:** 230.1s  
**Finished:** 2026-11-30T05:25:19+00:00  

## Data

| as_of | failed_checks | from_issuers | funds | ran | stocks |
|---|---|---|---|---|---|
| 2026-11-27 | 0 | 368 | 7392 | 2026-11-30T05:21:33+00:00 | 8287 |

## Log
## The function, its code, its schedule

- `05:21:29` justhodl-etf-universe: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T05:19:34
- `05:21:30` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eu_build.py']
- `05:21:31` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `05:21:31` ✅ the function and justhodl-etf-universe-daily cron(12 12 * * ? *) (UTC, target justhodl-etf-universe) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `05:21:32` ✅ manifest uploaded: 1053 entries + justhodl-etf-universe-daily cron(12 12 * * ? *); backup backups/schedule-manifest/20261130T052131Z/ in the private bucket
## First light: one run

- `05:21:33` ONE run started by hand at 05:21:33 UTC (HTTP 202)
- `05:24:34` data/etf-universe.json was written 05:24:31 UTC, 177 s after the start
## What it wrote

- `05:24:42` version 1.0.0, generated 2026-11-30T05:21:33+00:00, as of 2026-11-27, run 133.0 s
- `05:24:42` totals: {"funds": 7392, "current": 7254, "aum": 18697932104843, "w1": 10906028504, "w5": 63641718904, "w20": 214967339664, "in5": 1641, "out5": 1388}
- `05:24:42` sources: {"funds": {"etfg": 5564, "fmp": 1460, "issuer": 368}, "aum_usd": {"etfg": 11458477542849, "fmp": 2345930935285, "issuer": 4893523626709}, "holdings": {"FMP holdings file": 6384, "none": 737, "Direxion daily file": 138, "iShares fund download": 133}, "funds_in_both_issuer_and_etf_global": 307, "splits_taken_out": 12, "days_set_aside": 98, "round_trips_netted": 90, "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T05:22:29+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": "2026-11-30T05:00:55+00:00", "ssga": "2026-11-30T04:54:32+00:00", "invesco": "2026-11-30T04:54:49+00:00", "proshares": "2026-11-30T04:54:35+00:00", "direxion": "2026-11-30T04:54:45+00:00", "fmp": "2026-11-30T04:54:45+00:00"}, "fmp_profile_date": "2026-11-29"}}
- `05:24:42` ✅ as of 2026-11-27: 7392 funds, 7254 with a current reading, $18.70tn of assets
- `05:24:42` ✅ read from: issuers' own figures 368 funds ($4.89tn), ETF Global 5564 funds, estimated from FMP 1460
- `05:24:42` ✅ aum by asset class sums to the whole: 18697932104843 against 18697932104843
- `05:24:42` ✅ w1 by asset class sums to the whole: 10906028504 against 10906028504
- `05:24:42` ✅ w5 by asset class sums to the whole: 63641718904 against 63641718904
- `05:24:42` ✅ w20 by asset class sums to the whole: 214967339664 against 214967339664
- `05:24:42` in1       [('VOO', 14423, 1.396, 18, 'etfg', None), ('SPY', 10525, 1.352, 2, 'etfg', None), ('QQQ', 5752, 1.26, 4, 'etfg', None), ('SGOV', 2502, 2.056, 2, 'issuer', None), ('IVV', -428, -0.05, 2, 'issuer', None), ('VEU', 623, 0.971, 8, 'etfg', None)]
- `05:24:42` out1      [('SOXX', 850, 2.478, -2, 'issuer', None), ('VCIT', 254, 0.368, -1, 'etfg', None), ('SEQ', -13, -0.196, -2, 'etfg', None), ('IWM', 269, 0.353, -3, 'issuer', None), ('SOXS', -199, -17.283, -2, 'etfg', None), ('IBIT', -2080, -4.472, -7, 'issuer', None)]
- `05:24:42` in5       [('VOO', 14423, 1.396, 18, 'etfg', None), ('SPY', 10525, 1.352, 2, 'etfg', None), ('QQQ', 5752, 1.26, 4, 'etfg', None), ('SOXL', 2998, 19.849, 4, 'etfg', None), ('QQQM', 2857, 2.687, 6, 'etfg', None), ('SGOV', 2502, 2.056, 2, 'issuer', None)]
- `05:24:42` out5      [('CNEQ', -2442, -74.186, 1, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('IBIT', -2080, -4.472, -7, 'issuer', None), ('ALAI', -1591, -75.204, 2, 'etfg', 'Nov 20 created and redeemed again'), ('GLD', -1206, -0.994, 0, 'etfg', None), ('IQMM', -840, -4.667, 0, 'issuer', None), ('XLV', -831, -1.719, -3, 'etfg', None)]
- `05:24:42` in20      [('VOO', 14423, 1.396, 18, 'etfg', None), ('QQQ', 5752, 1.26, 4, 'etfg', None), ('SPY', 10525, 1.352, 2, 'etfg', None), ('IVV', -428, -0.05, 2, 'issuer', None), ('QQQM', 2857, 2.687, 6, 'etfg', None), ('VTI', 2192, 0.331, 40, 'etfg', None)]
- `05:24:42` out20     [('SOXS', -199, -17.283, -2, 'etfg', None), ('IBIT', -2080, -4.472, -7, 'issuer', None), ('GOVT', -278, -0.72, -2, 'issuer', None), ('SOXX', 850, 2.478, -2, 'issuer', None), ('XLE', -296, -0.757, 4, 'etfg', None), ('CNEQ', -2442, -74.186, 1, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside')]
- `05:24:42` in5_pct   [('ENHV', 687, 95.747, 0, 'etfg', None), ('SVIX', 261, 58.772, 7, 'etfg', 'Nov 6 a day set aside'), ('EXUS', 45, 34.578, 0, 'etfg', None), ('AGGM', 50, 27.645, 0, 'etfg', None), ('FXN', 316, 26.842, 0, 'etfg', 'Nov 16 a day set aside'), ('KRE', 960, 23.621, 1, 'etfg', None)]
- `05:24:42` out5_pct  [('ALAI', -1591, -75.204, 2, 'etfg', 'Nov 20 created and redeemed again'), ('CNEQ', -2442, -74.186, 1, 'etfg', 'Nov 2 created and redeemed again; Nov 20 created and redeemed again; Nov 23 a day set aside'), ('ATFV', -441, -71.14, 0, 'etfg', 'Nov 20 created and redeemed again'), ('ISVL', -194, -62.538, 0, 'etfg', None), ('VXX', -164, -37.014, 0, 'etfg', None), ('GCOR', -282, -33.139, 0, 'etfg', None)]
- `05:24:42` runs_in   [('VEA', 426, 0.195, 40, 'etfg', None), ('VTI', 2192, 0.331, 40, 'etfg', None), ('VWO', 150, 0.135, 40, 'etfg', None), ('VXUS', 550, 0.356, 40, 'etfg', None), ('FQAL', 250, 12.378, 29, 'etfg', None), ('IUSG', 262, 0.842, 20, 'issuer', None)]
- `05:24:42` runs_out  [('AKRE', -36, -0.747, -19, 'etfg', None), ('PPA', -39, -0.543, -19, 'etfg', None), ('DRAM', -636, -5.114, -14, 'etfg', None), ('BSCQ', -267, -10.406, -8, 'etfg', None), ('HGER', -230, -5.515, -8, 'etfg', None), ('AVL', -14, -7.694, -7, 'etfg', None)]
- `05:24:42` largest   [('VOO', 14423, 1.396, 18, 'etfg', None), ('IVV', -428, -0.05, 2, 'issuer', None), ('SPY', 10525, 1.352, 2, 'etfg', None), ('VTI', 2192, 0.331, 40, 'etfg', None), ('QQQ', 5752, 1.26, 4, 'etfg', None), ('VEA', 426, 0.195, 40, 'etfg', None)]
- `05:24:42` ✅ every board has its rows, and a flow's share of assets stays between -100% and 100%
- `05:24:42` look-through bought [('AAPL', 4039), ('NVDA', 3133), ('MSFT', 2708), ('AMZN', 1668), ('AVGO', 1265), ('GOOGL', 1156), ('META', 951), ('MU', 863), ('TSLA', 842), ('GOOG', 790)]
- `05:24:42` look-through sold [('AGPXX', -308), ('TLN', -176), ('TSM', -110), ('NBIS', -92), ('NTRA', -62), ('ANT', -60), ('SNOW', -55), ('SE', -54), ('QXO', -51), ('FIGR', -49)]
- `05:24:42` ✅ look-through boards are filled, and no stock is owned more than whole
- `05:24:42` ✅ the whole tables: 7392 funds, 8287 securities held by a fund
- `05:24:42` funds with a recent note: 86; e.g. [('TCAF', 'Nov 23 created and redeemed again'), ('ARKK', 'Nov 24 created and redeemed again'), ('NUDG', 'Oct 30 created and redeemed again'), ('ARKW', 'Nov 24 created and redeemed again'), ('ARKQ', 'Nov 23 created and redeemed again'), ('CARY', 'Nov 16 split taken out'), ('FNOV', 'Nov 23 a day set aside'), ('FXN', 'Nov 16 a day set aside')]
- `05:24:45` ✅ 7392 fund documents and 8287 stock documents are in the bucket
## Funds, one by one

- `05:24:45` SPY: aum $778.6bn, 1d 1828, 5d 10525, 20d 10728 ($m), run 2, as of 2026-11-27, source etfg, 41 days, holdings 505 from FMP holdings file as of 2026-11-28; notes []
- `05:24:46` IVV: aum $847.3bn, 1d 585, 5d -428, 20d 8468 ($m), run 2, as of 2026-11-27, source issuer, 130 days, holdings 509 from iShares fund download as of 2026-11-27; notes []
- `05:24:46` QQQ: aum $456.4bn, 1d 1078, 5d 5752, 20d 21180 ($m), run 4, as of 2026-11-27, source etfg, 41 days, holdings 106 from FMP holdings file as of 2026-11-28; notes []
- `05:24:46` VOO: aum $1033.4bn, 1d 1929, 5d 14423, 20d 44093 ($m), run 18, as of 2026-11-25, source etfg, 40 days, holdings 517 from FMP holdings file as of 2026-11-28; notes []
- `05:24:46` TLT: aum $49.1bn, 1d 81, 5d 629, 20d 1758 ($m), run 3, as of 2026-11-27, source issuer, 130 days, holdings 49 from iShares fund download as of 2026-11-27; notes []
- `05:24:46` IBIT: aum $44.4bn, 1d -329, 5d -2080, 20d -4662 ($m), run -7, as of 2026-11-27, source issuer, 130 days, holdings 2 from iShares fund download as of 2026-11-27; notes []
- `05:24:46` SOXL: aum $15.1bn, 1d 487, 5d 2998, 20d 6497 ($m), run 4, as of 2026-11-27, source etfg, 41 days, holdings 44 from Direxion daily file as of 2026-11-27; notes []
- `05:24:47` ARKK: aum $5.5bn, 1d -61, 5d 276, 20d 244 ($m), run -1, as of 2026-11-25, source etfg, 39 days, holdings 44 from FMP holdings file as of 2026-11-28; notes [['2026-11-24', '193.6 million shares created from 2026-11-10 and redeemed again by 2026-11-24 (a heartbeat trade): only what stayed is counted']]
- `05:24:47` JEPI: aum $46.0bn, 1d -8, 5d -40, 20d 551 ($m), run -1, as of 2026-11-27, source etfg, 36 days, holdings 135 from FMP holdings file as of 2026-11-28; notes []
- `05:24:47` TQQQ: aum $29.7bn, 1d -124, 5d 1170, 20d 4682 ($m), run -1, as of 2026-11-27, source issuer, 130 days, holdings 129 from FMP holdings file as of 2026-11-28; notes []
- `05:25:14` ✅ 334 fund documents read: no identifier stands in a ticker's place or in a name (0 found)
- `05:25:14` ✅ IVV opens with 509 holdings and 130 days; AAPL is held by 886 funds (15.62% of its shares): ['VOO', 'VTI', 'IVV', 'SPY', 'VUG', 'QQQ']
## Through the site

- `05:25:15` ✅ /data/etf-universe.json answers 200, 416 KB, the document expected
- `05:25:16` ✅ /data/etf-universe/funds.json answers 200, 1671 KB, the document expected
- `05:25:17` ✅ /data/etf-universe/stocks.json answers 200, 1147 KB, the document expected
- `05:25:18` ✅ /data/etf-universe/f/IVV.json answers 200, 13 KB, the document expected
- `05:25:18` ✅ /data/etf-universe/s/AAPL.json answers 200, 6 KB, the document expected
## The run's own account

- `05:25:19` ✅ no error, timeout or memory failure in its log: []
- `05:25:19` ✅ the ETF universe is lit: 2026-11-27, 7392 funds, 8287 securities held by a fund

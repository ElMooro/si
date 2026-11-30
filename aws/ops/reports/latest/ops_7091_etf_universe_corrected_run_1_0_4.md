# 7091 - the ETF universe: the corrected run of 1.0.4, 2026-11-30T15:01+00:00

**Status:** success  
**Duration:** 114.7s  
**Finished:** 2026-11-30T15:03:09+00:00  

## Data

| as_of | aum_tn | failed_checks | funds | lines_told_apart | ran |
|---|---|---|---|---|---|
| 2026-11-27 | 15.76 | 0 | 5962 | 50476 | 2026-11-30T15:01:16+00:00 |

## Log
## The function, its code, its schedule

- `15:01:14` justhodl-etf-universe: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T15:00:13
- `15:01:15` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eu_build.py']
- `15:01:15` ✅ the function and justhodl-etf-universe-daily cron(12 12 * * ? *) (UTC, target justhodl-etf-universe) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `15:01:16` ✅ the deployed manifest already declares justhodl-etf-universe-daily cron(12 12 * * ? *)
## What is published now

- `15:01:16` version 1.0.3, generated 2026-11-30T13:59:26+00:00, as of 2026-11-27: 5962 funds, $15.76tn of assets; flows 1d 11298, 5d 63587, 20d 215258 ($m)
- `15:01:16` most owned by funds: [('AIR', 96.24, 168), ('PFC', 95.51, 13), ('NXST', 94.76, 185), ('TRN', 93.4, 163), ('ECPG', 89.4, 135), ('CNH', 88.36, 163), ('NHC', 79.42, 141), ('EQIX', 78.7, 469), ('AGL', 77.31, 82), ('GPI', 73.46, 139)]
- `15:01:16` what funds must sell: [('AGPXX', -308), ('TLN', -176), ('TSM', -110), ('NBIS', -92), ('NTRA', -62), ('ANT', -60), ('SNOW', -55), ('SE', -54)]
## One run

- `15:01:17` ONE run started by hand at 15:01:16 UTC (HTTP 202)
- `15:02:56` data/etf-universe.json was written 15:02:53 UTC, 96 s after the start
## What it wrote

- `15:03:05` version 1.0.4, generated 2026-11-30T15:01:17+00:00, as of 2026-11-27, run 86.1 s
- `15:03:05` totals: {"funds": 5962, "current": 5826, "aum": 15757880993122, "w1": 11298002060, "w5": 63586929207, "w20": 215257812094, "in5": 1649, "out5": 1388}
- `15:03:05` sources: {"funds": {"etfg": 5452, "issuer": 434, "fmp": 76}, "aum_usd": {"etfg": 11244258982341, "issuer": 4475644118433, "fmp": 37977892348}, "holdings": {"FMP holdings file": 5466, "none": 115, "Direxion daily file": 138, "iShares fund download": 243}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 104, "round_trips_netted": 91, "mutual_fund_share_classes_left_out": 48, "not_trading_left_out": 1529, "assets_taken_from_holdings": 3, "lines_not_the_us_security": {"FMP holdings file": 2046, "iShares fund download": 48430}, "us_exchanges": ["bats", "cboe bzx", "iex", "nasdaq", "new york stock exchange inc.", "nyse", "nyse american", "nyse arca", "nyse mkt llc", "txe"], "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T05:22:29+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": "2026-11-30T11:45:41+00:00", "ssga": "2026-11-30T11:40:41+00:00", "invesco": "2026-11-30T11:41:07+00:00", "proshares": "2026-11-30T11:40:43+00:00", "direxion": "2026-11-30T11:40:58+00:00", "fmp": "2026-11-30T11:40:58+00:00"}, "fmp_profile_date": "2026-11-29"}}
- `15:03:05` ✅ version 1.0.4 published: 5962 funds in the headline and in the whole table
- `15:03:05` lines that carry a US ticker and are not that security: {'FMP holdings file': 2046, 'iShares fund download': 48430}
- `15:03:05` ✅ 50476 lines of funds' holdings are told apart from the US stock whose ticker they carry; 1529 tickers that no longer trade and 48 share classes stay out
- `15:03:05` most owned by funds: [('OFG', 44.97, 139), ('DXC', 44.89, 131), ('VMRK', 44.83, 191), ('WKC', 42.46, 132), ('ATEN', 41.02, 131), ('GBX', 40.71, 113), ('TRN', 40.66, 129), ('UNFI', 40.53, 135), ('WERN', 40.35, 124), ('YELP', 40.28, 144), ('SBH', 40.27, 122), ('VC', 40.22, 142)]
- `15:03:05` what funds must buy: [('AAPL', 4044, 757), ('NVDA', 3137, 859), ('MSFT', 2713, 856), ('AMZN', 1644, 769), ('AVGO', 1266, 768), ('GOOGL', 1163, 717), ('META', 952, 752), ('MU', 864, 704), ('TSLA', 829, 555), ('GOOG', 793, 497)]
- `15:03:05` what funds must sell: [('TLN', -176, 180), ('TSM', -113, 291), ('NBIS', -94, 172), ('NTRA', -62, 242), ('ANT', -60, 124), ('SE', -56, 124), ('SNOW', -55, 337), ('QXO', -51, 111), ('FIGR', -49, 96), ('HEI-A', -45, 91)]
- `15:03:05` ✅ the stock most owned by funds is owned 44.97% (it read 96%)
- `15:03:05` ✅ no board of the look-through carries a money fund's or a mutual fund's share class
- `15:03:05` AIR (AAR Corp.): 130 funds hold 31.39% of its shares; largest holders [('IJR', 2400953), ('IWM', 1047114), ('VTI', 951390), ('VB', 857843), ('XAR', 683675), ('DFAT', 587266)]
- `15:03:05` ✅ AAR Corp's holders no longer count IEFA's Airbus
- `15:03:05` IEFA's line for Airbus as published: [[None, 'AIRBUS GROUP (AIR)', 0.52721, 4544935.0, 973105994.08]]
- `15:03:05` ✅ in IEFA's holdings Airbus is listed by name, its home ticker after it, and opens no US stock
- `15:03:05` ✅ funds: 5962 before, 5962 now
- `15:03:05` ✅ current: 5826 before, 5826 now
- `15:03:05` ✅ aum: 15757881 $m before, 15757881 $m now (funds and flows are untouched by this rule)
- `15:03:05` ✅ w1: 11298 $m before, 11298 $m now (funds and flows are untouched by this rule)
- `15:03:05` ✅ w5: 63587 $m before, 63587 $m now (funds and flows are untouched by this rule)
- `15:03:05` ✅ w20: 215258 $m before, 215258 $m now (funds and flows are untouched by this rule)
- `15:03:05` ✅ as of 2026-11-27: 5962 funds, 5826 with a current reading, $15.76tn of assets
- `15:03:05` ✅ aum by asset class sums to the whole: 15757880993122 against 15757880993122
- `15:03:05` ✅ w1 by asset class sums to the whole: 11298002060 against 11298002060
- `15:03:05` ✅ w5 by asset class sums to the whole: 63586929207 against 63586929207
- `15:03:05` ✅ w20 by asset class sums to the whole: 215257812094 against 215257812094
- `15:03:05` largest: [('VOO', 1033), ('IVV', 847), ('SPY', 779), ('VTI', 662), ('QQQ', 456), ('VEA', 218), ('VUG', 208), ('VTV', 190), ('IEFA', 185), ('SPYM', 182), ('BND', 168), ('VXUS', 154), ('IEMG', 139), ('AGG', 139)]
- `15:03:05` issuers: [('Vanguard', 117, 4546), ('iShares', 485, 4518), ('SSgA', 187, 2076), ('Invesco', 251, 956), ('Charles Schwab', 34, 617), ('JPMorgan', 81, 355), ('First Trust', 337, 282), ('Dimensional Fund Advisors', 32, 186)]
- `15:03:05` in1   [('VOO', 1929), ('SPY', 1828), ('QQQ', 1078), ('SGOV', 937), ('IVV', 585), ('VEU', 548), ('SOXL', 487), ('QQQM', 480)]
- `15:03:05` out1  [('SOXX', -718), ('VCIT', -389), ('SEQ', -356), ('IWM', -356), ('SOXS', -339), ('IBIT', -329), ('IAUM', -321), ('BAI', -277)]
- `15:03:05` in5   [('VOO', 14423), ('SPY', 10525), ('QQQ', 5752), ('SOXL', 2998), ('QQQM', 2857), ('SGOV', 2502), ('VTI', 2192), ('IEF', 2128)]
- `15:03:05` out5  [('CNEQ', -2442), ('IBIT', -2080), ('ALAI', -1591), ('GLD', -1206), ('IQMM', -840), ('XLV', -831), ('BNDX', -818), ('DRAM', -636)]
- `15:03:05` the largest funds: [('VOO', 1033, 'etfg'), ('IVV', 847, 'issuer'), ('SPY', 779, 'etfg'), ('VTI', 662, 'etfg'), ('QQQ', 456, 'etfg'), ('VEA', 218, 'etfg'), ('VUG', 208, 'etfg'), ('VTV', 190, 'etfg'), ('IEFA', 185, 'issuer'), ('SPYM', 182, 'etfg'), ('BND', 168, 'etfg'), ('VXUS', 154, 'etfg'), ('IEMG', 139, 'issuer'), ('AGG', 139, 'issuer'), ('VGT', 128, 'etfg'), ('SCHD', 124, 'etfg'), ('SGOV', 122, 'issuer'), ('IJH', 121, 'issuer'), ('GLD', 120, 'etfg'), ('VIG', 114, 'etfg'), ('IWF', 113, 'issuer'), ('VWO', 112, 'etfg'), ('XLK', 109, 'etfg'), ('QQQM', 106, 'etfg'), ('VO', 104, 'etfg'), ('IJR', 104, 'issuer'), ('RSP', 104, 'etfg'), ('ITOT', 94, 'issuer'), ('BNDX', 85, 'etfg'), ('IWD', 84, 'issuer'), ('VYM', 81, 'etfg'), ('VT', 81, 'etfg'), ('VB', 77, 'etfg'), ('IWM', 76, 'issuer'), ('EFA', 75, 'issuer'), ('SCHX', 72, 'etfg'), ('IVW', 70, 'issuer'), ('VCIT', 69, 'etfg'), ('SCHF', 65, 'etfg'), ('VEU', 64, 'etfg')]
- `15:03:05` ✅ none of the forty largest funds is an estimate from FMP's file, and none stands twice
## Through the site

- `15:03:06` ✅ /data/etf-universe.json answers 200, 419 KB, the corrected document
- `15:03:07` ✅ /data/etf-universe/funds.json answers 200, 1407 KB, the corrected document
- `15:03:07` ✅ /data/etf-universe/f/IVV.json answers 200, 13 KB, the corrected document
- `15:03:07` ✅ /data/etf-universe/s/AIR.json answers 200, 6 KB, the corrected document
## The run's own account

- `15:03:08` 13:27:41 REPORT RequestId: d1698633-cde7-4f22-acd4-dc38359d778d	Duration: 92201.34 ms	Billed Duration: 92535 ms	Memory Size: 3008 MB	Max Memory Used: 1719 MB	Init Duration: 333.56 ms	
XRAY TraceId: 1-6b0d7971-36d310b81ef38c6e706761b7	SegmentId: 0e3fe03394affe1b	Sampled: true
- `15:03:08` 14:00:45 REPORT RequestId: e62c3262-13f1-4411-86ba-fcf08042e131	Duration: 79224.34 ms	Billed Duration: 79498 ms	Memory Size: 3008 MB	Max Memory Used: 1699 MB	Init Duration: 272.95 ms	
XRAY TraceId: 1-6b0d813e-4aa9815b5586417b57a2d022	SegmentId: c75e163bdb470fbc	Sampled: true
- `15:03:08` 15:02:52 REPORT RequestId: 6b76a5e8-e668-485c-b952-3394cd952e85	Duration: 94643.25 ms	Billed Duration: 94974 ms	Memory Size: 3008 MB	Max Memory Used: 1695 MB	Init Duration: 330.62 ms	
XRAY TraceId: 1-6b0d8fbd-6635bb50686f52fc3c26d625	SegmentId: 041061702b4bb964	Sampled: true
- `15:03:09` ✅ no error, timeout or memory failure in its log in the last hour: []
- `15:03:09` ✅ the ETF universe is corrected: 2026-11-27, 5962 funds, $15.76tn

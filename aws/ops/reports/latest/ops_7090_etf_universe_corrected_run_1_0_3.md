# 7090 - the ETF universe: the corrected run of 1.0.3, 2026-11-30T13:59+00:00

**Status:** failure  
**Duration:** 93.9s  
**Finished:** 2026-11-30T14:00:57+00:00  

## Error

```
SystemExit: 1
```

## Data

| as_of | aum_tn | failed_checks | funds | not_trading_left_out | ran |
|---|---|---|---|---|---|
| 2026-11-27 | 15.76 | 1 | 5962 | 1529 | 2026-11-30T13:59:25+00:00 |

## Log
## The function, its code, its schedule

- `13:59:24` justhodl-etf-universe: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T13:58:17
- `13:59:24` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eu_build.py']
- `13:59:25` ✅ the function and justhodl-etf-universe-daily cron(12 12 * * ? *) (UTC, target justhodl-etf-universe) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `13:59:25` ✅ the deployed manifest already declares justhodl-etf-universe-daily cron(12 12 * * ? *)
## What is published now

- `13:59:25` version 1.0.2, generated 2026-11-30T13:26:09+00:00, as of 2026-11-27: 7344 funds, $18.21tn of assets; flows 1d 11298, 5d 63587, 20d 215258 ($m)
- `13:59:25` estimated from FMP's file: 1456 funds, $2.34tn
## One run

- `13:59:26` ONE run started by hand at 13:59:25 UTC (HTTP 202)
- `14:00:46` data/etf-universe.json was written 14:00:46 UTC, 80 s after the start
## What it wrote

- `14:00:55` version 1.0.3, generated 2026-11-30T13:59:26+00:00, as of 2026-11-27, run 68.2 s
- `14:00:55` totals: {"funds": 5962, "current": 5826, "aum": 15757880993122, "w1": 11298002060, "w5": 63586929207, "w20": 215257812094, "in5": 1649, "out5": 1388}
- `14:00:55` sources: {"funds": {"etfg": 5452, "issuer": 434, "fmp": 76}, "aum_usd": {"etfg": 11244258982341, "issuer": 4475644118433, "fmp": 37977892348}, "holdings": {"FMP holdings file": 5466, "none": 115, "Direxion daily file": 138, "iShares fund download": 243}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 104, "round_trips_netted": 91, "mutual_fund_share_classes_left_out": 48, "not_trading_left_out": 1529, "assets_taken_from_holdings": 3, "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T05:22:29+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": "2026-11-30T11:45:41+00:00", "ssga": "2026-11-30T11:40:41+00:00", "invesco": "2026-11-30T11:41:07+00:00", "proshares": "2026-11-30T11:40:43+00:00", "direxion": "2026-11-30T11:40:58+00:00", "fmp": "2026-11-30T11:40:58+00:00"}, "fmp_profile_date": "2026-11-29"}}
- `14:00:55` ✅ version 1.0.3 published: 5962 funds in the headline and in the whole table
- `14:00:55` ✅ 1529 tickers that only FMP's file knows and FMP says do not trade were left out; every ticker in the table is a ticker (0 are not)
- `14:00:55` ✅ no mutual fund's share class is among the funds (48 left out)
- `14:00:55` estimated from FMP's file now: 76 funds, $38.0bn; the largest [('DUHP', 12.4), ('DFSV', 7.7), ('FBCG', 7.3), ('DCOR', 3.2), ('DFAR', 1.7), ('AMJB', 0.8), ('BBHL', 0.5), ('DXUV', 0.5), ('BBHM', 0.4), ('USOI', 0.3), ('MSBT', 0.3), ('ABND', 0.3), ('BGGG', 0.2), ('BLDX', 0.2)]
- `14:00:55` left the table: 1382 funds that carried $2.44tn; the largest [('FFEU', 'Barclays ETN+ FI Enhanced ', 213), ('JJEB', 'iPath B Bloomberg Engy Ttl', 121), ('GLD®', '', 120), ('COWB', 'iPath B Bloomberg Lvstck T', 112), ('JJTB', 'iPath B Bloomberg Tin Ttl ', 112), ('BALB', 'iPath B Bloomberg Cotton T', 112), ('JJGB', 'iPath B Bloomberg Grains T', 111), ('JJAB', 'iPath B Bloomberg Agltr Tt', 107), ('BJJN', 'iPath B Bloomberg Nickel T', 107), ('SPLG', 'State Street SPDR Portfoli', 107), ('JJUB', 'iPath B Bloomberg Aluminum', 106), ('JJSB', 'iPath B Bloomberg Softs Tt', 103), ('JJPB', 'iPath B Bloomberg Prec Mtl', 102), ('SGGB', 'iPath B Bloomberg Sugar Tt', 102), ('JJMB', 'iPath B Bloomberg Indl Mtl', 100), ('JJCB', 'iPath B Bloomberg Copper T', 100)]
- `14:00:55` ✅ assets: $18.21tn before, $15.76tn now; what left carried $2.44tn
- `14:00:55` ✅ w1: 11298 $m before, 11298 $m now; what left carried 0 $m
- `14:00:55` ✅ w5: 63587 $m before, 63587 $m now; what left carried 0 $m
- `14:00:55` ✅ w20: 215258 $m before, 215258 $m now; what left carried 0 $m
- `14:00:55` ✗ as of 2026-11-27: 5962 funds, 5826 with a current reading, $15.76tn of assets
- `14:00:55` ✅ aum by asset class sums to the whole: 15757880993122 against 15757880993122
- `14:00:55` ✅ w1 by asset class sums to the whole: 11298002060 against 11298002060
- `14:00:55` ✅ w5 by asset class sums to the whole: 63586929207 against 63586929207
- `14:00:55` ✅ w20 by asset class sums to the whole: 215257812094 against 215257812094
- `14:00:55` largest: [('VOO', 1033), ('IVV', 847), ('SPY', 779), ('VTI', 662), ('QQQ', 456), ('VEA', 218), ('VUG', 208), ('VTV', 190), ('IEFA', 185), ('SPYM', 182), ('BND', 168), ('VXUS', 154), ('IEMG', 139), ('AGG', 139)]
- `14:00:55` issuers: [('Vanguard', 117, 4546), ('iShares', 485, 4518), ('SSgA', 187, 2076), ('Invesco', 251, 956), ('Charles Schwab', 34, 617), ('JPMorgan', 81, 355), ('First Trust', 337, 282), ('Dimensional Fund Advisors', 32, 186)]
- `14:00:55` in1   [('VOO', 1929), ('SPY', 1828), ('QQQ', 1078), ('SGOV', 937), ('IVV', 585), ('VEU', 548), ('SOXL', 487), ('QQQM', 480)]
- `14:00:55` out1  [('SOXX', -718), ('VCIT', -389), ('SEQ', -356), ('IWM', -356), ('SOXS', -339), ('IBIT', -329), ('IAUM', -321), ('BAI', -277)]
- `14:00:55` in5   [('VOO', 14423), ('SPY', 10525), ('QQQ', 5752), ('SOXL', 2998), ('QQQM', 2857), ('SGOV', 2502), ('VTI', 2192), ('IEF', 2128)]
- `14:00:55` out5  [('CNEQ', -2442), ('IBIT', -2080), ('ALAI', -1591), ('GLD', -1206), ('IQMM', -840), ('XLV', -831), ('BNDX', -818), ('DRAM', -636)]
- `14:00:55` the largest funds: [('VOO', 1033, 'etfg'), ('IVV', 847, 'issuer'), ('SPY', 779, 'etfg'), ('VTI', 662, 'etfg'), ('QQQ', 456, 'etfg'), ('VEA', 218, 'etfg'), ('VUG', 208, 'etfg'), ('VTV', 190, 'etfg'), ('IEFA', 185, 'issuer'), ('SPYM', 182, 'etfg'), ('BND', 168, 'etfg'), ('VXUS', 154, 'etfg'), ('IEMG', 139, 'issuer'), ('AGG', 139, 'issuer'), ('VGT', 128, 'etfg'), ('SCHD', 124, 'etfg'), ('SGOV', 122, 'issuer'), ('IJH', 121, 'issuer'), ('GLD', 120, 'etfg'), ('VIG', 114, 'etfg'), ('IWF', 113, 'issuer'), ('VWO', 112, 'etfg'), ('XLK', 109, 'etfg'), ('QQQM', 106, 'etfg'), ('VO', 104, 'etfg'), ('IJR', 104, 'issuer'), ('RSP', 104, 'etfg'), ('ITOT', 94, 'issuer'), ('BNDX', 85, 'etfg'), ('IWD', 84, 'issuer'), ('VYM', 81, 'etfg'), ('VT', 81, 'etfg'), ('VB', 77, 'etfg'), ('IWM', 76, 'issuer'), ('EFA', 75, 'issuer'), ('SCHX', 72, 'etfg'), ('IVW', 70, 'issuer'), ('VCIT', 69, 'etfg'), ('SCHF', 65, 'etfg'), ('VEU', 64, 'etfg')]
- `14:00:55` ✅ none of the forty largest funds is an estimate from FMP's file, and none stands twice
## Through the site

- `14:00:55` ✅ /data/etf-universe.json answers 200, 419 KB, the corrected document
- `14:00:56` ✅ /data/etf-universe/funds.json answers 200, 1407 KB, the corrected document
- `14:00:56` ✅ /data/etf-universe/f/IVV.json answers 200, 13 KB, the corrected document
## The run's own account

- `14:00:57` 12:13:35 REPORT RequestId: e76b0d68-10b0-494b-826c-cdab11493f78	Duration: 78187.28 ms	Billed Duration: 78429 ms	Memory Size: 3008 MB	Max Memory Used: 1723 MB	Init Duration: 240.87 ms	
XRAY TraceId: 1-6b0d6821-4dae93994aa2f8a542e5aed3	SegmentId: 99fd6048e323d7d0	Sampled: true
- `14:00:57` 13:27:41 REPORT RequestId: d1698633-cde7-4f22-acd4-dc38359d778d	Duration: 92201.34 ms	Billed Duration: 92535 ms	Memory Size: 3008 MB	Max Memory Used: 1719 MB	Init Duration: 333.56 ms	
XRAY TraceId: 1-6b0d7971-36d310b81ef38c6e706761b7	SegmentId: 0e3fe03394affe1b	Sampled: true
- `14:00:57` 14:00:45 REPORT RequestId: e62c3262-13f1-4411-86ba-fcf08042e131	Duration: 79224.34 ms	Billed Duration: 79498 ms	Memory Size: 3008 MB	Max Memory Used: 1699 MB	Init Duration: 272.95 ms	
XRAY TraceId: 1-6b0d813e-4aa9815b5586417b57a2d022	SegmentId: c75e163bdb470fbc	Sampled: true
- `14:00:57` ✅ no error, timeout or memory failure in its log in the last hour: []

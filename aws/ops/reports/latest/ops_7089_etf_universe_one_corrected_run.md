# 7089 - the ETF universe: one corrected run, 2026-11-30T13:26+00:00

**Status:** success  
**Duration:** 108.3s  
**Finished:** 2026-11-30T13:27:55+00:00  

## Data

| as_of | aum_tn | failed_checks | funds | left_out | ran |
|---|---|---|---|---|---|
| 2026-11-27 | 18.21 | 0 | 7344 | 48 | 2026-11-30T13:26:08+00:00 |

## Log
## The function, its code, its schedule

- `13:26:07` justhodl-etf-universe: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T13:25:14
- `13:26:08` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eu_build.py']
- `13:26:08` ✅ the function and justhodl-etf-universe-daily cron(12 12 * * ? *) (UTC, target justhodl-etf-universe) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `13:26:08` ✅ the deployed manifest already declares justhodl-etf-universe-daily cron(12 12 * * ? *)
## What is published now

- `13:26:08` version 1.0.0, generated 2026-11-30T12:12:17+00:00, as of 2026-11-30: 7392 funds, $18.70tn of assets; flows 1d 11298, 5d 63588, 20d 215259 ($m)
- `13:26:08` share classes among the funds: 48, carrying $487.9bn; with a flow reading: 0
## One run

- `13:26:09` ONE run started by hand at 13:26:08 UTC (HTTP 202)
- `13:27:46` data/etf-universe.json was written 13:27:42 UTC, 93 s after the start
## What it wrote

- `13:27:54` version 1.0.2, generated 2026-11-30T13:26:09+00:00, as of 2026-11-27, run 85.6 s
- `13:27:54` totals: {"funds": 7344, "current": 7208, "aum": 18210128062984, "w1": 11298002060, "w5": 63586929207, "w20": 215257812094, "in5": 1649, "out5": 1388}
- `13:27:54` sources: {"funds": {"etfg": 5452, "issuer": 436, "fmp": 1456}, "aum_usd": {"etfg": 11244258982341, "issuer": 4623550918433, "fmp": 2342318162210}, "holdings": {"FMP holdings file": 6259, "none": 704, "Direxion daily file": 138, "iShares fund download": 243}, "funds_in_both_issuer_and_etf_global": 740, "splits_taken_out": 12, "days_set_aside": 104, "round_trips_netted": 91, "mutual_fund_share_classes_left_out": 48, "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T05:22:29+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": "2026-11-30T11:45:41+00:00", "ssga": "2026-11-30T11:40:41+00:00", "invesco": "2026-11-30T11:41:07+00:00", "proshares": "2026-11-30T11:40:43+00:00", "direxion": "2026-11-30T11:40:58+00:00", "fmp": "2026-11-30T11:40:58+00:00"}, "fmp_profile_date": "2026-11-29"}}
- `13:27:54` ✅ version 1.0.2 published: 7344 funds in the headline and in the whole table
- `13:27:54` ✅ no share class of a mutual fund is among the funds; 48 left out (ETF Global lists none of them)
- `13:27:54` ✅ funds: 7392 before, 7344 now (48 share classes were among them)
- `13:27:54` ✅ assets: $18.70tn before, $18.21tn now; the share classes carried $487.9bn
- `13:27:54` ✅ w1: 11298 $m before, 11298 $m now (the share classes carried no flow)
- `13:27:54` ✅ w5: 63588 $m before, 63587 $m now (the share classes carried no flow)
- `13:27:54` ✅ w20: 215259 $m before, 215258 $m now (the share classes carried no flow)
- `13:27:54` ✅ as of 2026-11-27: 7344 funds, 7208 with a current reading, $18.21tn of assets
- `13:27:54` ✅ aum by asset class sums to the whole: 18210128062984 against 18210128062984
- `13:27:54` ✅ w1 by asset class sums to the whole: 11298002060 against 11298002060
- `13:27:54` ✅ w5 by asset class sums to the whole: 63586929207 against 63586929207
- `13:27:54` ✅ w20 by asset class sums to the whole: 215257812094 against 215257812094
- `13:27:54` largest: [('VOO', 1033), ('IVV', 847), ('SPY', 779), ('VTI', 662), ('QQQ', 456), ('VEA', 218), ('FFEU', 213), ('VUG', 208), ('VTV', 190), ('IEFA', 185), ('SPYM', 182), ('BND', 168), ('VXUS', 154), ('IEMG', 139)]
- `13:27:54` issuers: [('iShares', 588, 4547), ('Vanguard', 118, 4546), ('Other', 817, 2261), ('SSgA', 210, 2185), ('Invesco', 359, 978), ('Charles Schwab', 35, 617), ('JPMorgan', 99, 360), ('First Trust', 365, 283)]
- `13:27:54` in1   [('VOO', 1929), ('SPY', 1828), ('QQQ', 1078), ('SGOV', 937), ('IVV', 585), ('VEU', 548), ('SOXL', 487), ('QQQM', 480)]
- `13:27:54` out1  [('SOXX', -718), ('VCIT', -389), ('SEQ', -356), ('IWM', -356), ('SOXS', -339), ('IBIT', -329), ('IAUM', -321), ('BAI', -277)]
- `13:27:54` in5   [('VOO', 14423), ('SPY', 10525), ('QQQ', 5752), ('SOXL', 2998), ('QQQM', 2857), ('SGOV', 2502), ('VTI', 2192), ('IEF', 2128)]
- `13:27:54` out5  [('CNEQ', -2442), ('IBIT', -2080), ('ALAI', -1591), ('GLD', -1206), ('IQMM', -840), ('XLV', -831), ('BNDX', -818), ('DRAM', -636)]
- `13:27:54` ✅ no board carries a share class
## Through the site

- `13:27:54` ✅ /data/etf-universe.json answers 200, 417 KB, the corrected document
- `13:27:55` ✅ /data/etf-universe/funds.json answers 200, 1663 KB, the corrected document
- `13:27:55` ✅ /data/etf-universe/f/IVV.json answers 200, 13 KB, the corrected document
## The run's own account

- `13:27:55` 12:13:35 REPORT RequestId: e76b0d68-10b0-494b-826c-cdab11493f78	Duration: 78187.28 ms	Billed Duration: 78429 ms	Memory Size: 3008 MB	Max Memory Used: 1723 MB	Init Duration: 240.87 ms	
XRAY TraceId: 1-6b0d6821-4dae93994aa2f8a542e5aed3	SegmentId: 99fd6048e323d7d0	Sampled: true
- `13:27:55` ✅ no error, timeout or memory failure in its log in the last hour: []
- `13:27:55` ✅ the ETF universe is corrected: 2026-11-27, 7344 funds, $18.21tn

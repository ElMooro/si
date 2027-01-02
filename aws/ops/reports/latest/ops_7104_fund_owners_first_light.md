# 7104 - registered funds from N-PORT: first light, 2026-11-30T18:11+00:00

**Status:** success  
**Duration:** 163.0s  
**Finished:** 2026-11-30T18:13:57+00:00  

## Data

| failed_checks | funds | net_assets_bn | ran | stocks |
|---|---|---|---|---|
| 0 | 13900 | 45326 | 2026-11-30T18:11:15+00:00 | 8060 |

## Log
## The function, its code, its schedule

- `18:11:14` justhodl-fund-owners: python3.12, 4096 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T18:08:30
- `18:11:14` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'fo_build.py']
- `18:11:15` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `18:11:15` ✅ the function and justhodl-fund-owners-daily cron(52 23 * * ? *) (UTC, target justhodl-fund-owners) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `18:11:15` ✅ manifest uploaded: 1058 entries + justhodl-fund-owners-daily cron(52 23 * * ? *); backup backups/schedule-manifest/20261130T181115Z/ in the private bucket
## First light: one run

- `18:11:15` ONE run started by hand at 18:11:15 UTC (HTTP 202)
- `18:13:47` data/fund-owners.json was written 18:13:47 UTC, 151 s after the start
## What it wrote

- `18:13:55` period {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}; totals {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 304432696151, "stocks": 8060, "stocks_value": 25219844377809, "bought": 1882178945416, "sold": 1784646047622}; run 122.9 s
- `18:13:55` ✅ 13900 funds with $45.3tn of assets in the headline and in the whole table; 8060 stocks
- `18:13:55` dollars in and out: sold $3678bn, redeemed $3373bn, new money $304bn, reinvested $185bn; by wrapper [('Mutual and other funds', 8656, -219.5), ('ETF', 5175, 436.0), ('Fund with an ETF share class', 69, 87.9)]; by management [('Active funds', 9266, -101.7), ('Index funds', 2520, 329.1)]
- `18:13:55` bought most [('AMD', 16.5), ('NVDA', 15.8), ('SNDK', 11.9), ('GOOGL', 11.9), ('GOOG', 10.2), ('AVGO', 10.1), ('AMAT', 8.6), ('UNH', 8.5)]; sold most [('MSFT', -14.9), ('MU', -9.8), ('META', -6.5), ('CRM', -5.8), ('NFLX', -5.5), ('LLY', -4.3), ('INTU', -3.9), ('HLT', -3.8)]
- `18:13:55` ✅ Apple's own page: 2108 funds hold it, the largest VANGUARD TOTAL STOCK MARKET INDEX FUND
- `18:13:55` ✅ the state holds the archives' mark and 8063 documents' marks
## The run's own account

- `18:13:57` ✅ no error, timeout or memory failure in its log: []
- `18:13:57` ✅ justhodl-fund-owners is lit

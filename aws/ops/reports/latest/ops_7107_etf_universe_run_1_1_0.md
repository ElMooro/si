# 7107 - the ETF universe: one run of 1.1.0, 2026-11-30T18:35+00:00

**Status:** success  
**Duration:** 185.6s  
**Finished:** 2026-11-30T18:39:00+00:00  

## Data

| classes | failed_checks | funds | ran | version |
|---|---|---|---|---|
| 10 | 0 | 5962 | 2026-11-30T18:35:56+00:00 | 1.1.0 |

## Log
## The function, its code, its schedule

- `18:35:54` justhodl-etf-universe: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T18:34:25
- `18:35:55` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eu_build.py']
- `18:35:55` ✅ the function and justhodl-etf-universe-daily cron(12 12 * * ? *) (UTC, target justhodl-etf-universe) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `18:35:56` ✅ the deployed manifest already declares justhodl-etf-universe-daily cron(12 12 * * ? *)
## What is published now

- `18:35:56` version 1.0.4, generated 2026-11-30T15:01:17+00:00, as of 2026-11-27: 5962 funds (5826 current), $15.76tn of assets; flows 1d 11298, 5d 63587, 20d 215258 ($m); holdings by source {'FMP holdings file': 5466, 'none': 115, 'Direxion daily file': 138, 'iShares fund download': 243}
## One run

- `18:35:56` ONE run started by hand at 18:35:56 UTC (HTTP 202)
- `18:38:50` data/etf-universe.json was written 18:38:48 UTC, 171 s after the start
## What it wrote

- `18:38:58` version 1.1.0, generated 2026-11-30T18:35:57+00:00, as of 2026-11-27, run 134.8 s
- `18:38:58` totals: {"funds": 5962, "current": 5826, "aum": 15838507326226, "w1": 7721245046, "w5": 62840314097, "w20": 215602597289, "in5": 1673, "out5": 1367}
- `18:38:58` holdings by source: {"FMP holdings file": 4193, "none": 115, "Direxion daily file": 138, "Innovator holdings file": 179, "iShares fund download": 243, "Global X full holdings file": 116, "ProShares daily holdings file": 160, "First Trust holdings page": 331, "VanEck holdings workbook": 92, "KraneShares holdings file": 26, "YieldMax holdings file": 62, "State Street daily holdings workbook": 185, "ARK daily holdings file": 8, "Vanguard holdings service (month-end)": 114}
- `18:38:58` ✅ version 1.1.0 published: 5962 funds and $15.84tn of assets (before: 5962, $15.76tn) - the funds and their flows are read as before
- `18:38:58`   US stocks                            funds hold $10098.6bn; 2691 funds have 1% or more in it; flows into it: 1 day $5.94bn, 5 days $47.62bn, 20 days $153.76bn
- `18:38:58`   Foreign stocks                       funds hold $2736.9bn; 1528 funds have 1% or more in it; flows into it: 1 day $0.87bn, 5 days $6.11bn, 20 days $26.83bn
- `18:38:58`   Treasuries                           funds hold $933.6bn; 894 funds have 1% or more in it; flows into it: 1 day $1.18bn, 5 days $7.73bn, 20 days $13.16bn
- `18:38:58`   Agency, mortgage and asset-backed    funds hold $265.9bn; 288 funds have 1% or more in it; flows into it: 1 day $0.11bn, 5 days $0.59bn, 20 days $2.37bn
- `18:38:58`   Municipal bonds                      funds hold $228.9bn; 149 funds have 1% or more in it; flows into it: 1 day $0.11bn, 5 days $1.25bn, 20 days $3.50bn
- `18:38:58`   Corporate and other bonds            funds hold $1079.0bn; 898 funds have 1% or more in it; flows into it: 1 day $-0.29bn, 5 days $-0.77bn, 20 days $11.81bn
- `18:38:58`   Cash                                 funds hold $211.9bn; 1493 funds have 1% or more in it; flows into it: 1 day $0.74bn, 5 days $2.07bn, 20 days $4.73bn
- `18:38:58`   Swaps, futures and options           funds hold $169.7bn; 968 funds have 1% or more in it; flows into it: 1 day $-0.04bn, 5 days $-0.40bn, 20 days $-0.48bn
- `18:38:58`   Other funds                          funds hold $144.2bn; 801 funds have 1% or more in it; flows into it: 1 day $0.05bn, 5 days $0.23bn, 20 days $1.59bn
- `18:38:58`   Not told                             funds hold $670.0bn; 1505 funds have 1% or more in it; flows into it: 1 day $-0.81bn, 5 days $-4.96bn, 20 days $-4.42bn
- `18:38:58` ✅ every asset class: US stocks $10.10tn, Treasuries $0.93tn, corporate and other bonds $1.08tn; not told 4.1%
- `18:38:58` ✅ funds read from their issuers' own files: 1654 (before: 381)
- `18:38:58`   SPY   holdings from State Street daily holdings workbook as of 2026-11-27 (505 lines): [['US stocks', 98.14], ['Foreign stocks', 1.73], ['Cash', 0.13]]
- `18:38:58`   BND   holdings from Vanguard holdings service (month-end) as of 2026-10-31 (10084 lines): [['Treasuries', 48.37], ['Corporate and other bonds', 29.61], ['Agency, mortgage and asset-backed', 20.82], ['Cash', 1.19]]
- `18:38:58`   AGG   holdings from iShares fund download as of 2026-11-27 (13548 lines): [['Treasuries', 46.52], ['Corporate and other bonds', 27.44], ['Agency, mortgage and asset-backed', 25.34], ['Cash', 0.65], ['Swaps, futures and options', 0.05]]
- `18:38:59`   TLT   holdings from iShares fund download as of 2026-11-27 (49 lines): [['Treasuries', 98.92], ['Cash', 1.08]]
- `18:38:59`   MUB   holdings from iShares fund download as of 2026-11-27 (7974 lines): [['Municipal bonds', 98.25], ['Cash', 1.75]]
- `18:38:59`   ARKK  holdings from ARK daily holdings file as of 2026-11-30 (44 lines): [['US stocks', 89.81], ['Not told', 8.81], ['Swaps, futures and options', 1.2], ['Cash', 0.18]]
- `18:38:59`   SMH   holdings from VanEck holdings workbook as of 2026-11-27 (26 lines): [['US stocks', 100.0]]
- `18:38:59` most owned by funds: [('CNR', 40.95, 130), ('OFG', 40.45, 139), ('DXC', 39.85, 130), ('ATEN', 37.97, 131), ('WKC', 37.73, 132), ('GBX', 36.11, 112), ('UNFI', 36.09, 135), ('YELP', 36.08, 144), ('TRN', 35.99, 128), ('WERN', 35.76, 124)]
- `18:38:59` ✅ the stock most owned by funds is owned 40.95%
## The run's own account

- `18:39:00` ✅ no error, timeout or memory failure in its log in the last hour: []
- `18:39:00` ✅ the universe 1.1.0 is published: 5962 funds, 10 asset classes

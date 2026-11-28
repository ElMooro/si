# 7015 - financial companies at the cost of equity: dry run on the runner (nothing written), 2026-11-28T16:54+00:00

**Status:** failure  
**Duration:** 20.2s  
**Finished:** 2026-11-28T16:54:28+00:00  

## Error

```
SystemExit: 1
```

## Data

| companies | failed_checks | financial | gfv_companies | gfv_deep_value_after | gfv_deep_value_now | gfv_financial | gfv_median_mos_after | gfv_median_mos_now | gfv_rating_changes | gfv_state_after | gfv_with_dcf | peak_memory_mb | seconds | writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4785 |  | 889 |  |  |  |  |  |  |  |  |  | 127 | 19.8 |  |
|  |  |  | 494 | 27 | 27 | 68 | -21.9 | -20.9 | 12 | MARKET_SIGNIFICANTLY_OVERVALUED | 439 |  |  |  |
|  | 1 |  |  |  |  |  |  |  |  |  |  |  |  | 0 |

## Log
## 1. The bank's own run, dry: which companies his list calls financial

- `16:54:28` the bank here: version 1.2.0 | summary: {"ok": true, "seconds": 19.8, "listed": 252, "asked": 0, "changed": [], "unchanged": 0, "banked_bytes": 0, "groups": {"premium": "derived", "country": "derived", "industry": "derived", "company": "derived"}, "wrote": 237, "peak_memory_mb": 127, "companies": 4785, "trouble": []}
- `16:54:28` ✅ the run finished and wrote nothing (0 writes refused)
- `16:54:28` ✅ his file has not changed since it was banked: nothing was fetched again (asked 0, unchanged 0)
- `16:54:28` ✅ the new version derives every document again from the files the bank holds ({'premium': 'derived', 'country': 'derived', 'industry': 'derived', 'company': 'derived'})
- `16:54:28` ✅ data/equity-risk-premium.json: derived again it says what the live document says, version aside
- `16:54:28` ✅ data/country-risk-premiums.json: derived again it says what the live document says, version aside
- `16:54:28` ✅ data/industry-benchmarks.json: derived again it says what the live document says, version aside
- `16:54:28` ✅ the map of 4785 companies to their industries is the live one, unchanged
- `16:54:28` rule: the companies his list places in the Financials sector (its Primary Sector column): he values a financial service company on its equity, at the cost of equity
- `16:54:28` financial companies: 889 of 4785 | the industries where every company is one: ['Bank (Money Center)', 'Banks (Regional)', 'Brokerage & Investment Banking', 'Financial Svcs. (Non-bank & Insurance)', 'Insurance (General)', 'Insurance (Life)', 'Insurance (Prop/Cas.)', 'Investments & Asset Management', 'Reinsurance']
- `16:54:28` industries that hold some financial companies and some that are not: {"Diversified": {"companies": 9, "sectors": {"Industrials": 6, "Financials": 3}}, "R.E.I.T.": {"companies": 171, "sectors": {"Real Estate": 131, "Financials": 40}}}
- `16:54:28` financial companies by industry: {"Banks (Regional)": 298, "Investments & Asset Management": 236, "Financial Svcs. (Non-bank & Insurance)": 148, "Insurance (Prop/Cas.)": 63, "R.E.I.T.": 40, "Brokerage & Investment Banking": 39, "Insurance (General)": 26, "Insurance (Life)": 15, "Bank (Money Center)": 14, "Reinsurance": 7, "Diversified": 3}
- `16:54:28` ✅ the industries wholly financial in his list are the nine ops 7012 read
- `16:54:28` ✅ 889 financial companies, each in the map, none twice
- `16:54:28` ✅ the list is written into the private map only (damodaran/derived/company-industry-us.json.gz)
- `16:54:28` ✅ the reader: a map from before the list marks no company financial (0); the new one 889
- `16:54:28`   V      Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   MA     Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   JPM    Bank (Money Center)                      financial True  cost of capital 4.98%, cost of equity 7.34%
- `16:54:28`   BAC    Bank (Money Center)                      financial True  cost of capital 4.98%, cost of equity 7.34%
- `16:54:28`   GS     Brokerage & Investment Banking           financial True  cost of capital 6.08%, cost of equity 9.17%
- `16:54:28`   MS     Brokerage & Investment Banking           financial True  cost of capital 6.08%, cost of equity 9.17%
- `16:54:28`   BLK    Investments & Asset Management           financial True  cost of capital 6.13%, cost of equity 6.89%
- `16:54:28`   BRK-B  Diversified                              financial True  cost of capital 7.30%, cost of equity 7.88%
- `16:54:28`   AXP    Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   PYPL   Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   COIN   Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   SCHW   Brokerage & Investment Banking           financial True  cost of capital 6.08%, cost of equity 9.17%
- `16:54:28`   PGR    Insurance (Prop/Cas.)                    financial True  cost of capital 5.78%, cost of equity 6.11%
- `16:54:28`   MET    Insurance (Life)                         financial True  cost of capital 5.60%, cost of equity 6.82%
- `16:54:28`   SPGI   Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   CME    Financial Svcs. (Non-bank & Insurance)   financial True  cost of capital 5.00%, cost of equity 8.27%
- `16:54:28`   AAPL   Computers/Peripherals                    financial False cost of capital 9.71%, cost of equity 9.97%
- `16:54:28`   PLD    R.E.I.T.                                 financial False cost of capital 5.32%, cost of equity 6.81%
- `16:54:28`   AMT    R.E.I.T.                                 financial False cost of capital 5.32%, cost of equity 6.81%
- `16:54:28`   CMCSA  Cable TV                                 financial False cost of capital 5.20%, cost of equity 7.25%
- `16:54:28`   XOM    Oil/Gas (Integrated)                     financial False cost of capital 5.07%, cost of equity 5.29%
- `16:54:28` ✅ banks, insurers, brokers, asset managers and card networks are financial; a phone maker, a warehouse landlord, a tower company, a cable company and an oil major are not
## 2. GF Value: the live document, at the rates it used and at the rates of the new rule

- `16:54:28` the live document: generated 2026-11-28T15:54:37.047383+00:00, version 1.1.0, 494 companies, MARKET_SIGNIFICANTLY_OVERVALUED, median margin of safety -20.9% | discounting {"market": 7, "industry": 432}
- `16:54:28` the engine here: version 1.2.0
- `16:54:28`   not reproduced: URI document 18.97 / 309.33 / SIGNIFICANTLY_OVERVALUED, here (19.04, 309.36, -95.0, 'SIGNIFICANTLY_OVERVALUED', 3)
- `16:54:28`   not reproduced: APD document 0.38 / 150.77 / SIGNIFICANTLY_OVERVALUED, here (0.4, 150.77, -95.0, 'SIGNIFICANTLY_OVERVALUED', 2)
- `16:54:28` ✗ at the rate each company's row names, the arithmetic here reproduces the live document for 492 of 494 companies
- `16:54:28` rates under the new rule: {'industry': 364, 'industry equity': 68, 'market': 7} | 68 companies change rate, 371 keep theirs
- `16:54:28` ✅ every company whose rate changes is one his list calls financial, and every financial company with a DCF changes (68)
- `16:54:28` ✅ a company that keeps its rate keeps its value and its rating: 371 of 371
- `16:54:28` ✅ each is now discounted at his cost of equity for its industry, which is never below the cost of capital it replaces
- `16:54:28`   Financial Svcs. (Non-bank & Insurance)    5.00% ->  8.27%  22: APO AXP CBOE CME COF COIN CPAY FDS FIS FISV GPN ICE JKHY MA MCO MSCI NDAQ PYPL SPGI SYF V XYZ
- `16:54:28`   Insurance (Prop/Cas.)                     5.78% ->  6.11%  12: ACGL AIG AIZ ALL CB CINF ERIE HIG L PGR TRV WRB
- `16:54:28`   Investments & Asset Management            6.13% ->  6.89%   9: AMP ARES BEN BLK BX IVZ NTRS STT TROW
- `16:54:28`   Bank (Money Center)                       4.98% ->  7.34%   5: BAC FITB KEY PNC USB
- `16:54:28`   Banks (Regional)                          4.98% ->  5.73%   5: CFG HBAN MTB RF TFC
- `16:54:28`   Insurance (Life)                          5.60% ->  6.82%   5: AFL GL MET PFG PRU
- `16:54:28`   Brokerage & Investment Banking            6.08% ->  9.17%   4: HOOD IBKR RJF SCHW
- `16:54:28`   Insurance (General)                       6.34% ->  6.95%   4: AJG AON BRO WTW
- `16:54:28`   Reinsurance                               5.64% ->  6.54%   1: EG
- `16:54:28`   Diversified                               7.30% ->  7.88%   1: BRK-B
- `16:54:28` ratings now (every company at its industry's cost of capital): {'DEEP_VALUE': 27, 'MODESTLY_UNDERVALUED': 103, 'FAIR': 86, 'MODESTLY_OVERVALUED': 67, 'SIGNIFICANTLY_OVERVALUED': 211} | median margin of safety -20.9% | MARKET_SIGNIFICANTLY_OVERVALUED
- `16:54:28` ratings with financial companies at the cost of equity:        {'DEEP_VALUE': 27, 'MODESTLY_UNDERVALUED': 97, 'FAIR': 88, 'MODESTLY_OVERVALUED': 69, 'SIGNIFICANTLY_OVERVALUED': 213} | median margin of safety -21.9% | MARKET_SIGNIFICANTLY_OVERVALUED
- `16:54:28` dropped by the engine's sanity bound: [] | the message at five or more deep value: sent now, sent after
- `16:54:28` among the 68 financial companies: DCF per share a median 0.93 times what it was (0.58 to 0.98); composite a median 0.99 times (0.79 to 1.00); median margin of safety 33.5% -> 33.5%
- `16:54:28` financial companies whose DCF is no longer positive at the cost of equity (the lens falls away, as it does for any company whose cash flows do not cover its debt): []
- `16:54:28` ratings that change: 12 of 494
- `16:54:28`   HOOD   Brokerage & Investment Banking          6.08% ->  9.17%  DCF     84.31 ->     65.44  value     60.26 ->     48.65  margin  -12.7% -> -39.6%  MODESTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `16:54:28`   NDAQ   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    171.64 ->    127.62  value    103.53 ->     85.92  margin   -5.4% -> -27.0%  FAIR -> MODESTLY_OVERVALUED
- `16:54:28`   MA     Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    976.24 ->    744.83  value    610.49 ->    517.92  margin   -9.2% -> -28.8%  FAIR -> MODESTLY_OVERVALUED
- `16:54:28`   V      Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    293.92 ->    228.33  value    261.51 ->    235.28  margin  -64.3% -> -82.6%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `16:54:28`   MCO    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    438.73 ->    333.58  value    360.59 ->    318.53  margin  -35.3% -> -53.2%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `16:54:28`   CBOE   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    601.33 ->    461.35  value    367.89 ->    311.90  margin    4.6% -> -12.6%  FAIR -> MODESTLY_OVERVALUED
- `16:54:28`   SPGI   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    686.25 ->    519.12  value    461.51 ->    394.66  margin    0.1% -> -16.9%  FAIR -> MODESTLY_OVERVALUED
- `16:54:28`   ICE    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    309.12 ->    230.73  value    201.26 ->    169.90  margin   11.3% ->  -5.1%  FAIR -> FAIR
- `16:54:28`   MSCI   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF   1021.96 ->    764.07  value    822.62 ->    685.08  margin   22.5% ->   7.0%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   AXP    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    567.95 ->    440.32  value    357.46 ->    306.40  margin   11.5% ->  -3.3%  FAIR -> FAIR
- `16:54:28`   CME    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    635.42 ->     486.9  value    395.95 ->    336.54  margin   20.9% ->   7.0%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   CPAY   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    426.96 ->    330.16  value    379.27 ->    340.55  margin  -20.8% -> -34.6%  MODESTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `16:54:28`   GPN    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    125.21 ->     86.16  value    115.75 ->    100.13  margin   16.2% ->   3.1%  FAIR -> FAIR
- `16:54:28`   JKHY   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    363.21 ->    280.16  value    237.22 ->    204.00  margin   23.3% ->  10.8%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   FDS    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    666.33 ->    506.73  value    454.65 ->    390.81  margin   28.9% ->  17.3%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   COIN   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    473.08 ->     365.3  value    319.96 ->    253.63  margin   66.5% ->  57.8%  DEEP_VALUE -> DEEP_VALUE
- `16:54:28`   FIS    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF     91.21 ->     66.32  value     68.06 ->     58.10  margin   58.6% ->  51.4%  DEEP_VALUE -> DEEP_VALUE
- `16:54:28`   XYZ    Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    102.14 ->      80.8  value    101.70 ->     93.16  margin   23.6% ->  16.6%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   PNC    Bank (Money Center)                     4.98% ->  7.34%  DCF    221.28 ->    182.72  value    237.59 ->    222.17  margin    6.3% ->  -0.2%  FAIR -> FAIR
- `16:54:28`   FISV   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    251.06 ->    181.76  value    183.77 ->    156.05  margin   66.5% ->  60.6%  DEEP_VALUE -> DEEP_VALUE
- `16:54:28`   SCHW   Brokerage & Investment Banking          6.08% ->  9.17%  DCF    288.23 ->    234.26  value    170.48 ->    156.62  margin   44.8% ->  39.9%  MODESTLY_UNDERVALUED -> MODESTLY_UNDERVALUED
- `16:54:28`   PYPL   Financial Svcs. (Non-bank & Insurance)  5.00% ->  8.27%  DCF    126.15 ->     99.06  value    129.08 ->    118.24  margin   54.2% ->  50.0%  DEEP_VALUE -> DEEP_VALUE
- `16:54:28`   ARES   Investments & Asset Management          6.13% ->  6.89%  DCF    275.03 ->    256.16  value    173.73 ->    166.19  margin   21.5% ->  17.9%  MODESTLY_UNDERVALUED -> FAIR
- `16:54:28`   AON    Insurance (General)                     6.34% ->  6.95%  DCF    511.01 ->    483.49  value    372.80 ->    361.79  margin    6.5% ->   3.7%  FAIR -> FAIR
- `16:54:28` ten deepest value now:   CHTR, APTV, COIN, FISV, SNDK, INTU, F, BXP, SMCI, FIS
- `16:54:28` ten deepest value after: CHTR, APTV, SNDK, INTU, F, FISV, BXP, SMCI, CMCSA, COIN
- `16:54:28` ✅ no company falls out of the document
- `16:54:28` ✅ every rate is one of his figures between 3% and 20%; none falls back to 9%
- `16:54:28` ✗ 1 check(s) failed

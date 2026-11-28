# 7009 - company list, beta rule and industry discount rates: dry run on the runner (nothing written), 2026-11-28T15:36+00:00

**Status:** failure  
**Duration:** 36.2s  
**Finished:** 2026-11-28T15:37:17+00:00  

## Error

```
SystemExit: 1
```

## Data

| companies | eva_betas_replaced | eva_companies | eva_creators_after | eva_creators_before | eva_lowest_wacc_after | eva_lowest_wacc_before | eva_median_wacc_after | eva_median_wacc_before | eva_placed | failed_checks | gfv_companies | gfv_deep_value_after | gfv_deep_value_before | gfv_median_mos_after | gfv_median_mos_before | gfv_rate_median | gfv_rating_changes | gfv_state_after | gfv_with_dcf | industries | megabytes | peak_memory_mb | seconds | writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4785 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  | 94 | 22.3 | 122 | 22.9 |  |
|  | 110 | 1500 | 682 | 685 | 4.01 | -20.08 | 8.33 | 8.22 | 1347 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  |  | 494 | 27 | 21 | -20.9 | -26.6 | 7.27 | 70 | MARKET_SIGNIFICANTLY_OVERVALUED | 435 |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  | 2 |  |  |  |  |  |  |  |  |  |  |  |  |  | 0 |

## Log
## 1. The bank's own run, dry, narrowed to his company list

- `15:37:04` the bank here: version 1.1.0
- `15:37:04` summary: {"ok": true, "seconds": 22.9, "listed": 252, "asked": 1, "changed": ["indname.xls"], "banked_bytes": 22255104, "in_bank": 252, "groups": {"premium": "derived", "country": "derived", "industry": "derived", "company": "derived"}, "wrote": 237, "wrote_keys": ["data/equity-risk-premium.json", "data/country-risk-premiums.json", "data/industry-benchmarks.json", "data/warm/damodaran/tables/beta-china.json", "data/warm/damodaran/tables/beta-emerging.json", "data/warm/damodaran/tables/beta-europe.json", "data/warm/damodaran/tables/beta-global.json", "data/warm/damodaran/tables/beta-india.json", "data/warm/damodaran/tables/beta-japan.json", "data/warm/damodaran/tables/beta-rest.json", "data/warm/damodaran/tables/beta-us.json", "data/warm/damodaran/tables/capex-us.json"], "peak_memory_mb": 122, "companies": 4785, "trouble": []}
- `15:37:04` ✅ the run finished and wrote nothing (0 writes refused)
- `15:37:04` ✅ his company list is the one file asked for and the one group derived: changed ['indname.xls'], groups {'premium': 'derived', 'country': 'derived', 'industry': 'derived', 'company': 'derived'}
- `15:37:04` ✗ the premium, country and industry documents are left as they are (their files did not change)
- `15:37:04` the document it would write to damodaran/derived/company-industry-us.json: version 1.1.0, file {"file": "indname.xls", "url": "https://pages.stern.nyu.edu/~adamodar/pc/datasets/indname.xls", "last_modified": "Thu, 08 Jan 2026 19:29:37 GMT", "bytes": 22255104}, sheet 'By industry', exchanges ['NYSE', 'NasdaqGS', 'NasdaqGM', 'NasdaqCM', 'NYSEAM', 'NYSEArca', 'BATS']
- `15:37:04` companies placed: 4785 in 94 industries | on other exchanges, not read: 43358 | set aside (one ticker, two industries): 0 []
- `15:37:04` industries his list uses that the banked US table does not have: []
- `15:37:04` ✅ the map's key is outside what the site serves: damodaran/derived/company-industry-us.json
- `15:37:04` ✅ the list places 4785 US-listed companies in 94 industries
- `15:37:04` ✅ every industry it uses is a row of the banked cost of capital table
- `15:37:04` ✅ the 43358 rows of other exchanges were not read as US companies
- `15:37:04` the industry table in the warehouse: as of 2026-01-05, 96 industries with figures | the reader: ok True, 4785 companies
- `15:37:04`   AAPL   -> Computers/Peripherals                      beta 1.35, cost of capital 9.71%
- `15:37:04`   MSFT   -> Software (System & Application)            beta 1.28, cost of capital 9.34%
- `15:37:04`   NVDA   -> Semiconductor                              beta 1.52, cost of capital 10.55%
- `15:37:04`   GOOGL  -> Software (Entertainment)                   beta 1.03, cost of capital 8.44%
- `15:37:04`   GOOG   -> Software (Entertainment)                   beta 1.03, cost of capital 8.44%
- `15:37:04`   AMZN   -> Retail (General)                           beta 0.81, cost of capital 7.27%
- `15:37:04`   META   -> Software (Entertainment)                   beta 1.03, cost of capital 8.44%
- `15:37:04`   BRK-B  -> Diversified                                beta 0.88, cost of capital 7.30%
- `15:37:04`   JPM    -> Bank (Money Center)                        beta 0.76, cost of capital 4.98%
- `15:37:04`   XOM    -> Oil/Gas (Integrated)                       beta 0.30, cost of capital 5.07%
- `15:37:04`   COP    -> Oil/Gas (Production and Exploration)       beta 0.72, cost of capital 6.25%
- `15:37:04`   ALL    -> Insurance (Prop/Cas.)                      beta 0.48, cost of capital 5.78%
- `15:37:04`   LMT    -> Aerospace/Defense                          beta 0.95, cost of capital 7.60%
- `15:37:04`   NOC    -> Aerospace/Defense                          beta 0.95, cost of capital 7.60%
- `15:37:04`   WMT    -> Retail (General)                           beta 0.81, cost of capital 7.27%
- `15:37:04`   UNH    -> Healthcare Support Services                beta 0.87, cost of capital 6.83%
- `15:37:04`   TSLA   -> Auto & Truck                               beta 1.46, cost of capital 9.38%
- `15:37:04`   V      -> Financial Svcs. (Non-bank & Insurance)     beta 0.97, cost of capital 5.00%
- `15:37:04`   KO     -> Beverage (Soft)                            beta 0.64, cost of capital 6.33%
- `15:37:04`   CVNA   -> Retail (Automotive)                        beta 0.94, cost of capital 6.78%
- `15:37:04` ✅ COP is ConocoPhillips' industry (Oil/Gas (Production and Exploration)), not the Frankfurt listing's
- `15:37:04` ✅ ALL is Allstate's industry (Insurance (Prop/Cas.)), not the Sydney listing's
- `15:37:04` ✅ a second share class is placed with its company: GOOG Software (Entertainment), BRK-B Diversified
- `15:37:04` the whole market in his table: beta 0.91, cost of capital 6.96%
- `15:37:04` cost of capital by industry: lowest Utility (General) 4.36%; Rubber& Tires 4.48%; Utility (Water) 4.93%; Banks (Regional) 4.98% | highest Computers/Peripherals 9.71%; Semiconductor Equip 9.89%; Semiconductor 10.55%; Software (Internet) 10.66% | median 7.09%
- `15:37:04` ✅ peak memory 122 MB, inside the 1,024 MB the function is given
## 2. EVA: the whole-market pass with every beta the company's own, and with the rule

- `15:37:04` the live document: generated 2026-11-28T05:28:57.559910+00:00, version 1.2.0 | Rf 4.85, credit spread 1.24, premium 4.41 (Damodaran implied ERP at the start of 2026-11, trailing 12 months with sustainable payout (data/equity-risk-premium.json))
- `15:37:04` the engine here: version 1.3.0, factor book available
- `15:37:04` premium of this run: {"pct": 4.41, "as_of": "2026-11-01", "measure": "sustainable_payout", "age_days": 27, "fixed": false}
- `15:37:17` live document's market block: 1500 valid, 685 creators (45.7%), medians {'eva_spread_pct': -0.67, 'roic_pct': 7.54, 'wacc_pct': 8.22}, regime MIXED
- `15:37:17` every beta the company's own: 1500 valid, 685 creators (45.7%), 815 destroyers, medians {'eva_spread_pct': -0.67, 'roic_pct': 7.54, 'wacc_pct': 8.22}, regime MIXED, super compounders 48
- `15:37:17` with the rule: 1500 valid, 682 creators (45.5%), 818 destroyers, medians {'eva_spread_pct': -0.69, 'roic_pct': 7.54, 'wacc_pct': 8.33}, regime MIXED, super compounders 50
- `15:37:17` ✅ both passes ran on the same 1500 companies
- `15:37:17` ✅ with the rule off the pass reproduces the live document's market block
- `15:37:17` where the betas came from: {'own': 1390, 'industry': 85, 'sector peers': 25} | set aside: 110 of 1500 | listed in the document: 110
- `15:37:17` ✅ every company's beta has a source, and with the rule off none is replaced
- `15:37:17` ✅ the rule touches a minority: 110 of 1500
- `15:37:17` sector peers' median usable beta: {"Basic Materials": 1.205, "Communication Services": 0.962, "Consumer Cyclical": 1.14, "Consumer Defensive": 0.511, "Energy": 0.692, "Financial Services": 0.853, "Healthcare": 0.838, "Industrials": 1.106, "Real Estate": 0.94, "Technology": 1.213, "Utilities": 0.534}
- `15:37:17` companies his list places: 1347 of 1500 (89.8%); the largest it does not: SPCX, ANT, AZN, RY, TTE, CELG-RI, ENB, MRSH, CNQ, BN, BAM, CP, EPD, CNI, SU, RACE, MFC, TRP, B, WPM, MPLX, IMO, HONA, CCEP, FNV, CVE, TRI, VYLR, TEVA, FER, SLF, ALC, P, NTR, ESLT, SUNB, FTS, CQP, PBA, BSP, CCJ, FWONK, TECK, FWONA, CLS, VMRK, KGC, ARXS, CBRS, BIP, BCE, RCI, ASND, FDXF, TU, WES, JHX, PAA, MGA, EMA, GIB, GFL, LOGI, PAAS, ECHO, ARCC, PS, MICC, WSE, MAIR, EQX, AGI, STLA, IAG, INIO, STN
- `15:37:17` ✅ his list places at least 85% of the companies of the pass (1347 of 1500)
- `15:37:17` ✅ a company whose own beta is used has the same cost of capital and spread as before: 1390 of 1500
- `15:37:17` ✅ after the rule every beta lies between 0.2 and 3.0
- `15:37:17` cost of capital across the pass: before -20.08% to 33.79% (median 8.22%, 39 below the risk-free rate, 5 negative) | after 4.01% to 17.49% (median 8.33%, 6 below the risk-free rate, 0 negative)
- `15:37:17` ✅ no company is left with a negative cost of capital (lowest 4.01%)
- `15:37:17` by where the beta came from: {"industry": 85, "sector peers": 25, "market": 0}
- `15:37:17` the largest companies whose beta is replaced (own -> used, from; cost of capital, spread):
- `15:37:17`   SPCX   $1759.9B  beta   0.000 -> 1.106  sector peers not in his list                        cost of capital   4.85% ->  9.73%  spread   -5.11 ->   -9.98
- `15:37:17`   ANT    $1240.0B  beta   0.000 -> 1.213  sector peers not in his list                        cost of capital   4.85% -> 10.04%  spread   -7.71 ->  -12.91
- `15:37:17`   XOM    $ 653.4B  beta   0.175 -> 0.299  industry     Oil/Gas (Integrated)                   cost of capital   5.59% ->  6.12%  spread    3.86 ->    3.33
- `15:37:17`   TTE    $ 191.6B  beta   0.050 -> 0.692  sector peers not in his list                        cost of capital   4.92% ->  7.41%  spread    4.45 ->    1.96
- `15:37:17`   COP    $ 161.7B  beta   0.134 -> 0.721  industry     Oil/Gas (Production and Exploration)   cost of capital   5.31% ->  7.68%  spread    4.30 ->    1.94
- `15:37:17`   LMT    $ 140.0B  beta   0.095 -> 0.945  industry     Aerospace/Defense                      cost of capital   5.26% ->  8.66%  spread   14.57 ->   11.17
- `15:37:17`   CELG-RI $ 125.9B  beta  -0.466 -> 0.838  sector peers not in his list                        cost of capital   3.26% ->  7.78%  spread   11.62 ->    7.11
- `15:37:17`   SNDK   $  97.2B  beta   5.647 -> 1.350  industry     Computers/Peripherals                  cost of capital  29.75% -> 10.80%  spread   62.65 ->   81.60
- `15:37:17`   NOC    $  79.8B  beta  -0.112 -> 0.945  industry     Aerospace/Defense                      cost of capital   4.48% ->  8.49%  spread    5.82 ->    1.81
- `15:37:17`   CVNA   $  76.9B  beta   3.650 -> 0.936  industry     Retail (Automotive)                    cost of capital  20.43% ->  8.84%  spread -182.15 -> -170.57
- `15:37:17`   ALL    $  67.4B  beta   0.137 -> 0.484  industry     Insurance (Prop/Cas.)                  cost of capital   5.39% ->  6.78%  spread   17.98 ->   16.59
- `15:37:17`   LNG    $  62.3B  beta  -0.008 -> 0.669  industry     Oil/Gas Distribution                   cost of capital   4.91% ->  7.05%  spread   13.32 ->   11.18
- `15:37:17`   OXY    $  54.2B  beta   0.169 -> 0.299  industry     Oil/Gas (Integrated)                   cost of capital   5.46% ->  5.96%  spread    1.68 ->    1.18
- `15:37:17`   HONA   $  53.1B  beta   0.080 -> 1.106  sector peers not in his list                        cost of capital   5.06% ->  8.63%  spread   10.49 ->    6.92
- `15:37:17`   TRI    $  48.4B  beta   0.188 -> 1.106  sector peers not in his list                        cost of capital   5.64% ->  9.49%  spread    3.93 ->    0.07
- `15:37:17`   BE     $  48.2B  beta   3.639 -> 1.251  industry     Electrical Equipment                   cost of capital  20.81% -> 10.34%  spread  -10.07 ->    0.39
- `15:37:17`   BIIB   $  39.1B  beta   0.171 -> 1.135  industry     Drugs (Biotechnology)                  cost of capital   5.48% ->  9.13%  spread   -3.33 ->   -6.98
- `15:37:17`   HSY    $  36.7B  beta   0.089 -> 0.607  industry     Food Processing                        cost of capital   5.18% ->  7.22%  spread   12.08 ->   10.04
- `15:37:17`   MDLN   $  36.2B  beta  -0.393 -> 0.909  industry     Healthcare Products                    cost of capital   3.48% ->  7.96%  spread    0.20 ->   -4.28
- `15:37:17`   ALAB   $  36.2B  beta   3.859 -> 1.518  industry     Semiconductor                          cost of capital  21.87% -> 11.54%  spread   -2.56 ->    7.76
- `15:37:17`   MSTR   $  32.9B  beta   3.608 -> 1.277  industry     Software (System & Application)        cost of capital  18.87% ->  9.77%  spread   -7.22 ->    1.88
- `15:37:17`   ESLT   $  32.1B  beta  -0.234 -> 1.106  sector peers not in his list                        cost of capital   3.87% ->  9.57%  spread    5.25 ->   -0.45
- `15:37:17`   KHC    $  31.4B  beta   0.082 -> 0.607  industry     Food Processing                        cost of capital   5.35% ->  6.88%  spread  -10.10 ->  -11.63
- `15:37:17`   COIN   $  28.3B  beta   3.353 -> 0.970  industry     Financial Svcs. (Non-bank & Insurance) cost of capital  19.64% ->  9.13%  spread  -18.52 ->   -8.01
- `15:37:17`   CRWV   $  24.6B  beta   7.674 -> 1.689  industry     Software (Internet)                    cost of capital  14.57% ->  6.97%  spread  -14.67 ->   -7.06
- `15:37:17`   ARXS   $  22.6B  beta   3.417 -> 1.106  sector peers not in his list                        cost of capital  19.09% ->  9.46%  spread  -16.96 ->   -7.32
- `15:37:17`   CRDO   $  21.7B  beta   3.291 -> 1.518  industry     Semiconductor                          cost of capital  19.36% -> 11.54%  spread   -1.47 ->    6.35
- `15:37:17`   GIS    $  19.2B  beta  -0.047 -> 0.607  industry     Food Processing                        cost of capital   4.71% ->  6.42%  spread   -5.55 ->   -7.26
- `15:37:17` turn from below their cost of capital to above it: 5 ['BE', 'ALAB', 'MSTR', 'CRDO', 'FPS'] | the other way: 8 ['MDLN', 'ESLT', 'FDXF', 'PACS', 'CPB', 'OCTV', 'MMED', 'FIGR']
- `15:37:17` top ten by spread before: MDT 331.9, ESS 256.8, KIM 80.0, MANH 67.2, SNDK 62.7, BKNG 56.1, FICO 55.1, APP 54.7, MEDP 52.4, STX 50.1
- `15:37:17` top ten by spread after:  MDT 331.9, ESS 256.8, SNDK 81.6, KIM 80.0, MANH 67.2, BKNG 56.1, FICO 55.1, APP 54.7, MEDP 52.4, STX 50.1
- `15:37:17` worst ten before: ESNT -3929.9, TARS -257.3, CVNA -182.1, KOD -170.5, SMMT -145.2, SRRK -117.6, NTSK -91.0, IMVT -89.2, VKTX -84.6, RYTM -78.2
- `15:37:17` worst ten after:  ESNT -3929.9, TARS -257.3, CVNA -170.6, KOD -170.5, SMMT -155.7, SRRK -117.6, NTSK -91.0, IMVT -89.2, VKTX -84.6, RYTM -78.2
- `15:37:17` the engine's fifty (48 in the book): 1 betas replaced ['XOM 0.175 -> 0.299 (industry)']; creators 36 before, 36 after; median cost of capital 8.24% -> 8.24%; median spread 5.48 -> 5.48
## 3. GF Value: every company of the live document, at 9% and at its industry's cost of capital

- `15:37:17` the live document: generated 2026-11-27T22:02:14.892594+00:00, version 1.0.1, 494 companies, MARKET_SIGNIFICANTLY_OVERVALUED, median margin of safety -26.6% | deep value 21, undervalued 86, fair 88, modestly over 68, significantly over 231
- `15:37:17` the engine here: version 1.1.0; weights {'dcf': 0.4, 'evebit': 0.35, 'graham': 0.25}; ten years of cash flow and 15.0x the tenth, growth held between 3.0% and 15.0%
- `15:37:17`   not reproduced at 9%: F document 34.26 / 34.26 / DEEP_VALUE, here (34.24, 34.24, 64.0, 'DEEP_VALUE', 1)
- `15:37:17`   not reproduced at 9%: FISV document 169.06 / 150.97 / DEEP_VALUE, here (169.04, 150.97, 59.3, 'DEEP_VALUE', 3)
- `15:37:17`   not reproduced at 9%: CNC document 193.82 / 145.83 / DEEP_VALUE, here (193.79, 145.83, 54.9, 'DEEP_VALUE', 1)
- `15:37:17`   not reproduced at 9%: ADBE document 593.58 / 476.78 / DEEP_VALUE, here (593.42, 476.71, 50.7, 'DEEP_VALUE', 3)
- `15:37:17` ✗ at 9% the arithmetic here reproduces the live document for 398 of 494 companies (DCF, composite and rating)
- `15:37:17` companies with a DCF lens: 435 of 494 (the others keep their value: the rate does not enter their lenses; one whose cash flow gave no positive value at 9% may gain the lens on a real run)
- `15:37:17` rates: {'industry': 428, 'market': 7} | lowest 4.98%, median 7.27%, highest 10.66% | above the old 9%: 58, below: 377
- `15:37:17` ✅ no company falls back to the flat 9%, and at least nine in ten get their own industry's rate ({'industry': 428, 'market': 7})
- `15:37:17` the industries with most companies: Financial Svcs. (Non-bank & Insurance) 5.00% (22); Software (System & Application) 9.34% (20); R.E.I.T. 5.32% (18); Healthcare Products 7.54% (16); Semiconductor 10.55% (14); Healthcare Support Services 6.83% (12); Insurance (Prop/Cas.) 5.78% (12); Machinery 7.70% (12); Heathcare Information and Technology 8.22% (12); Aerospace/Defense 7.60% (11); Hotel/Gaming 7.36% (10); Electronics (General) 7.85% (9); Computers/Peripherals 9.71% (8); Business & Consumer Services 7.23% (8)
- `15:37:17` not placed by his list (whole market's rate): BNY, HONA, MRSH, P, SKYD, VMRK, VYLR
- `15:37:17` companies the engine's own sanity bound would now drop (value more than twenty times the price or the reverse): []
- `15:37:17` ratings at 9%:              {'DEEP_VALUE': 21, 'MODESTLY_UNDERVALUED': 86, 'FAIR': 88, 'MODESTLY_OVERVALUED': 68, 'SIGNIFICANTLY_OVERVALUED': 231} | median margin of safety -26.6% | MARKET_SIGNIFICANTLY_OVERVALUED
- `15:37:17` ratings at industry rates: {'DEEP_VALUE': 27, 'MODESTLY_UNDERVALUED': 103, 'FAIR': 86, 'MODESTLY_OVERVALUED': 68, 'SIGNIFICANTLY_OVERVALUED': 210} | median margin of safety -20.9% | MARKET_SIGNIFICANTLY_OVERVALUED
- `15:37:17` the message the engine sends when five or more companies are deep value: sent at 9%, sent at industry rates
- `15:37:17` the DCF value per share: median 1.16 times what it was (from 0.78 to 4.86 times)
- `15:37:17` the composite value: median 1.05 times what it was (from 0.89 to 1.68); unchanged for 114 companies (held by the five-year price range, or no DCF lens)
- `15:37:17` companies whose rating changes: 70 of 494 (69 to a cheaper band, 1 to a dearer one)
- `15:37:17` the largest moves in margin of safety:
- `15:37:17`   MGM    Hotel/Gaming                         rate  7.36%  DCF     42.72 ->     77.29  value     31.14 ->     52.41  margin  -13.3% ->   32.7%  MODESTLY_OVERVALUED -> MODESTLY_UNDERVALUED
- `15:37:17`   DVA    Healthcare Support Services          rate  6.83%  DCF     87.23 ->    133.88  value    102.34 ->    127.22  margin  -60.7% ->  -29.3%  SIGNIFICANTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   NRG    Power                                rate  5.01%  DCF    101.53 ->    159.46  value     72.48 ->     95.66  margin  -29.5% ->    1.9%  MODESTLY_OVERVALUED -> FAIR
- `15:37:17`   ARE    R.E.I.T.                             rate  5.32%  DCF     60.58 ->    101.52  value     60.58 ->    101.52  margin   28.4% ->   57.3%  MODESTLY_UNDERVALUED -> DEEP_VALUE
- `15:37:17`   NEE    Power                                rate  5.01%  DCF      16.0 ->     39.34  value     41.77 ->     51.11  margin  -95.0% ->  -66.2%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   DOC    R.E.I.T.                             rate  5.32%  DCF     42.18 ->     61.35  value     20.93 ->     28.59  margin   -0.1% ->   26.7%  FAIR -> MODESTLY_UNDERVALUED
- `15:37:17`   NDAQ   Financial Svcs. (Non-bank & Insuranc rate  5.00%  DCF    119.55 ->    171.64  value     82.70 ->    103.53  margin  -32.0% ->   -5.4%  SIGNIFICANTLY_OVERVALUED -> FAIR
- `15:37:17`   HOOD   Brokerage & Investment Banking       rate  6.08%  DCF     66.34 ->     84.31  value     49.20 ->     60.26  margin  -38.0% ->  -12.7%  SIGNIFICANTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   OXY    Oil/Gas (Integrated)                 rate  5.07%  DCF     43.45 ->     65.35  value     39.32 ->     48.08  margin  -37.8% ->  -12.7%  SIGNIFICANTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   SBAC   R.E.I.T.                             rate  5.32%  DCF     19.68 ->     68.61  value    123.96 ->    150.05  margin  -43.3% ->  -18.4%  SIGNIFICANTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   INVH   R.E.I.T.                             rate  5.32%  DCF      14.1 ->     22.77  value     18.18 ->     21.65  margin  -53.2% ->  -28.6%  SIGNIFICANTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   KIM    Retail (REITs)                       rate  5.57%  DCF      9.84 ->     16.43  value     15.43 ->     18.07  margin  -68.7% ->  -44.1%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   MA     Financial Svcs. (Non-bank & Insuranc rate  5.00%  DCF    702.43 ->    976.24  value    500.96 ->    610.49  margin  -33.1% ->   -9.2%  SIGNIFICANTLY_OVERVALUED -> FAIR
- `15:37:17`   CVX    Oil/Gas (Integrated)                 rate  5.07%  DCF     123.9 ->    171.59  value    122.29 ->    141.37  margin  -73.7% ->  -50.3%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17` well-known companies:
- `15:37:17`   JPM    Bank (Money Center)                  rate  4.98%  DCF      None ->      None  value    400.41 ->    400.41  margin   19.3% ->   19.3%  FAIR -> FAIR
- `15:37:17`   NVDA   Semiconductor                        rate 10.55%  DCF    156.76 ->    139.18  value    125.95 ->    118.92  margin  -19.5% ->  -26.5%  MODESTLY_OVERVALUED -> MODESTLY_OVERVALUED
- `15:37:17`   META   Software (Entertainment)             rate  8.44%  DCF    311.32 ->    324.22  value    415.46 ->    420.62  margin  -51.4% ->  -49.5%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   UNH    Healthcare Support Services          rate  6.83%  DCF    226.28 ->    273.99  value    229.35 ->    248.44  margin  -53.2% ->  -41.4%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   MSFT   Software (System & Application)      rate  9.34%  DCF    136.27 ->    132.88  value    291.79 ->    290.43  margin  -68.9% ->  -69.7%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   XOM    Oil/Gas (Integrated)                 rate  5.07%  DCF     79.78 ->    109.04  value     92.84 ->    104.55  margin  -72.5% ->  -53.2%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   GOOGL  Software (Entertainment)             rate  8.44%  DCF     101.0 ->    104.86  value    158.58 ->    160.13  margin  -73.4% ->  -71.7%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   TSLA   Auto & Truck                         rate  9.38%  DCF     79.26 ->     77.23  value     75.67 ->     75.67  margin  -95.0% ->  -95.0%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   AMZN   Retail (General)                     rate  7.27%  DCF      8.56 ->     10.06  value     99.74 ->    100.34  margin  -95.0% ->  -95.0%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   AAPL   Computers/Peripherals                rate  9.71%  DCF    170.97 ->    162.45  value    167.59 ->    164.18  margin  -95.0% ->  -95.0%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   WMT    Retail (General)                     rate  7.27%  DCF     35.28 ->     41.18  value     42.55 ->     44.91  margin  -95.0% ->  -95.0%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17`   KO     Beverage (Soft)                      rate  6.33%  DCF     11.84 ->     16.02  value     38.39 ->     40.06  margin  -95.0% ->  -95.0%  SIGNIFICANTLY_OVERVALUED -> SIGNIFICANTLY_OVERVALUED
- `15:37:17` ten deepest value at 9%:              CHTR, APTV, SNDK, F, INTU, BXP, FISV, SMCI, GDDY, COIN
- `15:37:17` ten deepest value at industry rates: CHTR, APTV, FISV, COIN, SNDK, INTU, F, BXP, SMCI, CMCSA
- `15:37:17` ✅ every rate used is a cost of capital (between 3% and 20%)
- `15:37:17` ✅ the engine's sanity bound drops at most a handful (0 of 494)
- `15:37:17` ✗ 2 check(s) failed

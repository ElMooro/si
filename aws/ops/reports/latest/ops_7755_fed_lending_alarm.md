# ops 7755 - Fed lending alarm

**Status:** success  
**Duration:** 469.1s  
**Finished:** 2026-12-14T01:37:11+00:00  

## Data

| function_error | headline | missing | modified | since | version |
|---|---|---|---|---|---|
|  |  |  | 2026-12-14T01:36:25.000+0000 | 2026-12-14T01:27 |  |
| None |  |  |  |  |  |
|  | 1 of 4 alarm blocks flashing: Black swan STRESSED. | [] |  |  | 1.1.0 |

## Log
## A. deploy

- `01:37:11` ✅ result: {"ok": true, "headline": "1 of 4 alarm blocks flashing: Black swan STRESSED.", "parts": 28, "missing": [], "dry_run": false, "blocks": {"auctions": "CALM", "liquidity": "CALM", "stress": "CALM", "black_swan": "STRESSED"}}
## B. liquidity block

- `01:37:11` ✅ block CALM score 76.7 flagged 0 of 11
- `01:37:11` ✅ repo_spike | CALM | rank 80.0 | 2.5 bp on 2026-12-10
- `01:37:11` ✅ ig_ytw | CALM | rank 73.3 | 5.9 % on 2026-12-10
- `01:37:11` ✅ hy_ytw_liq | CALM | rank 68.7 | 8.72 % on 2026-12-10
- `01:37:11` ✅ tsy_fails | CALM | rank 65.4 | 230.086 $bn on 2026-12-02
- `01:37:11` ✅ fed_lending | CALM | rank 62.1 | 8.871 $bn on 2026-12-09
- `01:37:11` ✅   why: Banks' borrowing from the Fed $8.9B: higher than 62% of readings since 2002; it read $704.5B in Lehman 2008, $129.6B in March 2020, $21.4B in gilt crisis 2022.
- `01:37:11` ✅   worst: {"date": "2008-11-12", "value": 731.379} since 2002-12-18 level_bn None rise_bn None
- `01:37:11` ✅   episode aug2007: {"date": "2007-09-12", "value": 7.386, "rank": 100.0}
- `01:37:11` ✅   episode bear2008: {"date": "2008-04-02", "value": 144.796, "rank": 100.0}
- `01:37:11` ✅   episode lehman2008: {"date": "2008-10-15", "value": 704.462, "rank": 100.0}
- `01:37:11` ✅   episode aug2011: {"date": "2011-08-10", "value": 11.913, "rank": 58.1}
- `01:37:11` ✅   episode taper2013: {"date": "2013-05-29", "value": 0.418, "rank": 44.7}
- `01:37:11` ✅   episode repo2019: {"date": "2019-10-02", "value": 0.114, "rank": 32.7}
- `01:37:11` ✅   episode mar2020: {"date": "2020-04-08", "value": 129.637, "rank": 89.7}
- `01:37:11` ✅   episode gilt2022: {"date": "2022-10-05", "value": 21.415, "rank": 72.8}
- `01:37:11` ✅   episode mar2023: {"date": "2023-03-22", "value": 354.191, "rank": 95.9}
- `01:37:11` ✅   episode aug2024: {"date": "2024-08-07", "value": 105.772, "rank": 83.8}
- `01:37:11` ✅   episode apr2025: {"date": "2025-04-30", "value": 5.303, "rank": 57.8}
- `01:37:11` ✅ fed_balance | CALM | rank 55.7 | 0.0369 %chg on 2026-12-09
- `01:37:11` ✅ net_liquidity | CALM | rank 47.5 | 0.3151 %chg on 2026-12-09
- `01:37:11` ✅ fed_lending_rise | CALM | rank 45.7 | 1.272 x on 2026-12-09
- `01:37:11` ✅   why: Banks' borrowing from the Fed: $8.9 billion, +3.0 billion in 13 weeks (1.3x); no exponential rise. It shot up like this in Aug 2007, Bear Stearns 2008, Lehman 2008, March 2020, bank failures 2023 (not in the repo spike 2019, which stayed in repo).
- `01:37:11` ✅   worst: {"date": "2020-04-08", "value": 26.917, "level_bn": 129.6} since 2003-03-19 level_bn 8.87 rise_bn 2.96
- `01:37:11` ✅   episode aug2007: {"date": "2007-09-12", "value": 2.409, "rank": 88.0, "rise_bn": 7.2, "level_bn": 7.4, "band": "WATCH"}
- `01:37:11` ✅   episode bear2008: {"date": "2008-03-19", "value": 11.667, "rank": 99.8, "rise_bn": 104.2, "level_bn": 108.9, "band": "CRISIS"}
- `01:37:11` ✅   episode lehman2008: {"date": "2008-09-24", "value": 2.449, "rank": 99.8, "rise_bn": 246.9, "level_bn": 412.3, "band": "CRISIS"}
- `01:37:11` ✅   episode aug2011: {"date": "2011-08-10", "value": 0.831, "rank": 0.0, "rise_bn": -3.4, "level_bn": 11.9, "band": "CALM"}
- `01:37:11` ✅   episode taper2013: {"date": "2013-05-29", "value": 1.004, "rank": 0.3, "rise_bn": 0.0, "level_bn": 0.4, "band": "CALM"}
- `01:37:11` ✅   episode repo2019: {"date": "2019-10-02", "value": 1.002, "rank": 0.2, "rise_bn": 0.0, "level_bn": 0.1, "band": "CALM"}
- `01:37:11` ✅   episode mar2020: {"date": "2020-03-25", "value": 22.765, "rank": 99.8, "rise_bn": 109.1, "level_bn": 109.1, "band": "CRISIS"}
- `01:37:11` ✅   episode gilt2022: {"date": "2022-10-05", "value": 1.082, "rank": 13.9, "rise_bn": 2.0, "level_bn": 21.4, "band": "CALM"}
- `01:37:11` ✅   episode mar2023: {"date": "2023-03-15", "value": 14.284, "rank": 99.8, "rise_bn": 300.5, "level_bn": 318.1, "band": "CRISIS"}
- `01:37:11` ✅   episode aug2024: {"date": "2024-08-07", "value": 0.873, "rank": 0.0, "rise_bn": -16.1, "level_bn": 105.8, "band": "CALM"}
- `01:37:11` ✅   episode apr2025: {"date": "2025-04-09", "value": 0.752, "rank": 0.0, "rise_bn": -3.1, "level_bn": 4.6, "band": "CALM"}
- `01:37:11` ✅ fed_treasuries | CALM | rank 41.5 | 1.0972 %chg on 2026-12-09
- `01:37:11` ✅ dlod_peak | CALM | rank 31.0 | 9.406  on 2026-09-30
- `01:37:11` ✅ reserves_drop | CALM | rank 27.2 | 4.7865 % on 2026-12-09
- `01:37:11` ✅ history 2007-08-31: liquidity score 99.9 level 4
- `01:37:11` ✅ history 2008-01-18: liquidity score 99.8 level 4
- `01:37:11` ✅ history 2008-10-10: liquidity score 100.0 level 4
- `01:37:11` ✅ history 2019-09-13: liquidity score 89.5 level 1
- `01:37:11` ✅ history 2020-03-20: liquidity score 98.2 level 3
- `01:37:11` ✅ history 2023-03-17: liquidity score 98.1 level 4

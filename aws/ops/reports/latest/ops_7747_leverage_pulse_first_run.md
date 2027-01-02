# ops 7747 - leverage pulse first run

**Status:** success  
**Duration:** 940.3s  
**Finished:** 2026-12-13T22:12:27+00:00  

## Data

| bank_first | bank_last | bank_months | debt_b | duration | function_error | level | memory | missing_prices | modified | mom_pct | month | months | pace | seconds | since | timeout | yoy_b | yoy_pct | yoy_rank |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  | 1024 |  | 2026-12-13T22:12:06.000+0000 |  |  |  |  |  |  | 600 |  |  |  |
|  |  |  |  |  | None |  |  |  |  |  |  |  |  | 5.4 |  |  |  |  |  |
|  |  |  | 1360.7 |  |  | 0 |  |  |  | -6.1 | 2026-11 | 359 | growing slower |  | 1997-01 |  | 146.4 | 12.1 | 44.4 |
|  |  |  |  | 4.2 |  |  |  | [] |  |  |  |  |  |  |  |  |  |  |  |
| 1997-01 | 2026-11 | 359 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |

## Log
## A. first run

- `22:12:26` ✅ result: {"ok": true, "headline": "Margin debt $1361 billion, +12.1% on the year (growing slower). 3x money: piling into bull funds.", "margin_months": 359, "finra": "dated", "funds": 51, "priced": 41, "missing_prices": [], "dry_run": false}
- `22:12:26` ✅ headline: Margin debt $1361 billion, +12.1% on the year (growing slower). 3x money: piling into bull funds.
## margin debt

- `22:12:26` ✅ record {"month": "2026-06", "debt_b": 1502.1}; source {"name": "FINRA margin statistics (customer debit balances)", "link": "https://www.finra.org/rules-guidance/key-topics/margin-accounts/margin-statistics", "read": "dated", "file": "https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx"}
- `22:12:26` ✅ why: Margin debt $1361 billion (2026-11), +12.1% on the year: higher than 44% of year changes since 1997.
- `22:12:26` ✅ why: At past tops it read +80% on the year (dot-com top, March 2000), +63% on the year (credit top, July 2007), +20% on the year (January 2018 top), +42% on the year (meme-stock top, late 2021).
- `22:12:26` ✅ peak {"month": "2000-03", "name": "dot-com top, March 2000", "debt_b": 299.9, "yoy": 80.5}
- `22:12:26` ✅ peak {"month": "2007-07", "name": "credit top, July 2007", "debt_b": 416.4, "yoy": 62.6}
- `22:12:26` ✅ peak {"month": "2018-01", "name": "January 2018 top", "debt_b": 665.7, "yoy": 20.3}
- `22:12:26` ✅ peak {"month": "2021-10", "name": "meme-stock top, late 2021", "debt_b": 935.9, "yoy": 41.9}
## 3x funds

- `22:12:26` ✅ lean: piling into bull funds; flows {"bull": {"n": 33, "aum_b": 67.37, "d1_m": 1055.5, "d1_n": 33, "w1_m": 1026.8, "w1_n": 33, "m1_m": 4070.8, "m1_n": 33, "m3_m": null, "m3_n": 5}, "bear": {"n": 18, "aum_b": 3.07, "d1_m": 24.4, "d1_n": 18, "w1_m": 29.8, "w1_n": 18, "m1_m": -676.6, "m1_n": 18, "m3_m": null, "m3_n": 5}, "bull_minus_bear": {"d1_m": 1031.1, "w1_m": 997.0, "m1_m": 4747.4, "m3_m": null}}
- `22:12:26` ✅ perf {"bull": {"d1": 4.1, "w1": -10.1, "m1": -29.7, "m3": -42.1, "ytd": -15.0, "y1": -21.0, "n": 29}, "bear": {"d1": -2.1, "w1": 6.8, "m1": 16.5, "m3": 19.5, "ytd": -23.2, "y1": -21.1, "n": 12}}
- `22:12:26` ✅ why: Over the last month $4.1 billion went into 3x bull funds and $677 million went out of 3x inverse funds.
- `22:12:26` ✅ why: Bull funds hold $67.4 billion, 22 times the $3.1 billion in inverse funds.
- `22:12:26` ✅ why: Past month: 3x bull funds -29.7%, 3x inverse funds +16.5% (weighted by assets).
- `22:12:26` ✅ TQQQ bull aum 28.23B 1M 2383622240 perf {"d1": 3.5, "w1": -7.0, "m1": -24.0, "m3": -35.3, "ytd": -12.9, "y1": -18.2}
- `22:12:26` ✅ SOXL bull aum 14.70B 1M 1769752350 perf {"d1": 10.4, "w1": -11.7, "m1": -48.9, "m3": -72.3, "ytd": -19.7, "y1": -30.9}
- `22:12:26` ✅ SPXL bull aum 5.77B 1M 148424750 perf {"d1": 0.7, "w1": -13.8, "m1": -25.9, "m3": -29.0, "ytd": -8.9, "y1": -11.7}
- `22:12:26` ✅ UPRO bull aum 4.20B 1M 5015120 perf {"d1": 0.7, "w1": -9.6, "m1": -22.3, "m3": -25.6, "ytd": -4.8, "y1": -7.9}
- `22:12:26` ✅ TECL bull aum 3.66B 1M 369757750 perf {"d1": 3.5, "w1": -27.8, "m1": -47.1, "m3": -60.8, "ytd": -31.3, "y1": -37.2}
- `22:12:26` ✅ FAS bull aum 1.84B 1M -117033300 perf {"d1": -2.2, "w1": -11.4, "m1": -21.9, "m3": -18.4, "ytd": -15.7, "y1": -16.2}
- `22:12:26` ✅ TMF bull aum 1.76B 1M -132310900 perf {"d1": 0.8, "w1": 4.6, "m1": 3.1, "m3": 2.3, "ytd": -19.7, "y1": -22.9}
- `22:12:26` ✅ BULZ bull aum 1.57B 1M 0 perf {"d1": 6.1, "w1": -8.3, "m1": -33.5, "m3": -55.6, "ytd": -32.5, "y1": -37.8}
- `22:12:26` ✅ SQQQ bear aum 1.50B 1M -426418140 perf {"d1": -3.5, "w1": 6.1, "m1": 17.0, "m3": 22.1, "ytd": -30.7, "y1": -28.7}
- `22:12:26` ✅ SPXU bear aum 0.40B 1M -75524835 perf {"d1": -0.6, "w1": 9.7, "m1": 22.1, "m3": 21.7, "ytd": -14.1, "y1": -13.3}
- `22:12:26` ✅ SPXS bear aum 0.27B 1M -70904200 perf {"d1": -0.6, "w1": 9.7, "m1": 22.2, "m3": 21.4, "ytd": -14.2, "y1": -12.3}
- `22:12:26` ✅ TMV bear aum 0.17B 1M -15890700 perf {"d1": -0.6, "w1": -4.4, "m1": -3.6, "m3": -5.5, "ytd": 13.6, "y1": 16.8}
- `22:12:26` ✅ SDOW bear aum 0.15B 1M -19254705 perf {"d1": 1.0, "w1": 10.7, "m1": 20.9, "m3": 19.8, "ytd": -10.3, "y1": -7.5}
- `22:12:26` ✅ GDXD bear aum 0.13B 1M 0 perf {"d1": -1.2, "w1": 11.7, "m1": 7.3, "m3": 29.2, "ytd": -73.5, "y1": -74.7}
- `22:12:26` ✅ FAZ bear aum 0.09B 1M -4906550 perf {"d1": 2.2, "w1": 12.2, "m1": 25.6, "m3": 14.3, "ytd": -2.9, "y1": -3.2}
- `22:12:26` ✅ YANG bear aum 0.08B 1M -36044100 perf {"d1": -5.3, "w1": -3.8, "m1": 24.8, "m3": 28.2, "ytd": 58.6, "y1": 63.3}
## B. alarm board page

- `22:12:27` ✅ status 200, 13034 bytes, has script True, title Alarm Board · Treasury Auctions, Liquidity, Black Swan and Stress, Each Against Past Crises · JustHodl.AI

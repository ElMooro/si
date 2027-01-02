## 1. deploy and schedule

**Status:** success  
**Duration:** 314.8s  
**Finished:** 2026-12-17T10:18:17+00:00  

## Data

| hf_book_quarters | last | months | rolling12 | summary | years |
|---|---|---|---|---|---|
|  |  |  |  | {'period': '2026-09-30', 'prior': '2026-06-30', 'funds_followed': 77, 'funds_reported': 77, 'pickers': 55, 'overlap_pct': 4.58, 'overlap_yoy': 0.38, 'top20_share_pct': 24.13, 'top20_share_yoy': 1.52, 'longs_high_or_above': 279, 'shorts_high_or_above': 861, 'most_crowded': ['META', 'AMZN', 'TSM', 'NVDA', 'MSFT'], 'most_at_risk_long': ['W', 'GRAL', 'U', 'CNC', 'CVI'], 'most_at_risk_short': ['ASPI', 'TRON', 'EHMEF', 'INDP', 'VNDA'], 'basket_12m': {'m': '2026-11', 'basket': -20.39, 'bench': 7.25, 'spread': -27.63}, 'next_quarter': None, 'next_quarter_filed': None, 'basket_since': '2014-09'} |  |
|  |  |  | [{'m': '2026-09', 'basket': -7.72, 'bench': 14.48, 'spread': -22.2}, {'m': '2026-10', 'basket': -18.75, 'bench': 10.8, 'spread': -29.55}, {'m': '2026-11', 'basket': -20.39, 'bench': 7.25, 'spread': -27.63}] |  | [{'year': '2021', 'basket': -9.45, 'bench': 27.04, 'spread': -36.48, 'months': 12}, {'year': '2022', 'basket': -48.66, 'bench': -19.48, 'spread': -29.18, 'months': 12}, {'year': '2023', 'basket': 62.01, 'bench': 24.29, 'spread': 37.72, 'months': 12}, {'year': '2024', 'basket': 44.92, 'bench': 23.3, 'spread': 21.61, 'months': 12}, {'year': '2025', 'basket': 29.95, 'bench': 16.35, 'spread': 13.6, 'months': 12}, {'year': '2026', 'basket': -20.73, 'bench': 7.48, 'spread': -28.2, 'months': 11}] |
|  | {'m': '2026-11', 'basket': -5.14, 'bench': -3.02, 'n': 20, 'q': '2026-06-30', 'g': 3.83739, 'dd': -23.42, 'gb': 3.65164, 'ddb': -4.45} | 147 |  |  |  |
| ['2014-06-30', '2014-09-30', '2014-12-31', '2015-03-31', '2015-06-30', '2015-09-30', '2015-12-31', '2016-03-31', '2016-06-30', '2016-09-30', '2016-12-31', '2017-03-31', '2017-06-30', '2017-09-30', '2017-12-31', '2018-03-31', '2018-06-30', '2018-09-30', '2018-12-31', '2019-03-31', '2019-06-30', '2019-09-30', '2019-12-31', '2020-03-31', '2020-06-30', '2020-09-30', '2020-12-31', '2021-03-31', '2021-06-30', '2021-09-30', '2021-12-31', '2022-03-31', '2022-06-30', '2022-09-30', '2022-12-31', '2023-03-31', '2023-06-30', '2023-09-30', '2023-12-31', '2024-03-31', '2024-06-30', '2024-09-30', '2024-12-31', '2025-03-31', '2025-06-30', '2025-09-30', '2025-12-31', '2026-03-31', '2026-06-30', '2026-09-30'] |  |  |  |  |  |

## Log
- `10:13:03` deployed 2026-12-17T10:12:47.000+0000, 3008 MB, 900 s, disk 8192 MB
## 2. read the 13F windows, then build

- `10:17:15` round 1: read 13 windows (01jan2024-29feb2024_form13f.zip .. harvest-2026-12-01.zip), 0 errors, 0 left
- `10:17:15`   {"seconds": 0.6, "filings": 1, "added": 0, "periods": ["2026-09-30"]}
- `10:17:15`   {"seconds": 14.1, "filings": 93, "added": 0, "periods": ["2023-12-31", "2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31", "2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31", "2026-03-31", "2026-06-30", "2026-09-30"]}
- `10:17:15`   {"seconds": 14.3, "filings": 81, "added": 81, "periods": ["2025-12-31", "2026-03-31", "2026-06-30"]}
- `10:17:15` ✅ built 2026-09-30: 55 quarters in 233.0s
## 3. what it says

- `10:17:16` quarter 2022-12-31 funds 73 pickers 52 stocks 5503 overlap 2.62 top20 16.47
- `10:17:16` quarter 2023-03-31 funds 73 pickers 52 stocks 5254 overlap 3.2 top20 20.56
- `10:17:16` quarter 2023-06-30 funds 73 pickers 52 stocks 5078 overlap 3.47 top20 19.35
- `10:17:16` quarter 2023-09-30 funds 75 pickers 54 stocks 5042 overlap 4.17 top20 21.12
- `10:17:16` quarter 2023-12-31 funds 75 pickers 54 stocks 4982 overlap 3.45 top20 20.84
- `10:17:16` quarter 2024-03-31 funds 75 pickers 54 stocks 4908 overlap 3.77 top20 21.17
- `10:17:16` quarter 2024-06-30 funds 75 pickers 54 stocks 4865 overlap 3.63 top20 20.2
- `10:17:16` quarter 2024-09-30 funds 75 pickers 54 stocks 4745 overlap 2.96 top20 18.72
- `10:17:16` quarter 2024-12-31 funds 76 pickers 54 stocks 4739 overlap 3.27 top20 19.73
- `10:17:16` quarter 2025-03-31 funds 76 pickers 54 stocks 4711 overlap 3.31 top20 19.75
- `10:17:16` quarter 2025-06-30 funds 77 pickers 55 stocks 4863 overlap 3.52 top20 21.77
- `10:17:16` quarter 2025-09-30 funds 77 pickers 55 stocks 4997 overlap 4.2 top20 22.61
- `10:17:16` quarter 2025-12-31 funds 77 pickers 55 stocks 5142 overlap 4.02 top20 22.78
- `10:17:16` quarter 2026-03-31 funds 77 pickers 55 stocks 5284 overlap 3.13 top20 21.11
- `10:17:16` quarter 2026-06-30 funds 77 pickers 55 stocks 5461 overlap 3.53 top20 23.2
- `10:17:16` quarter 2026-09-30 funds 77 pickers 55 stocks 5532 overlap 4.58 top20 24.13
- `10:17:16` ⚠ quarters under 40 funds: ['2013-03-31']
## 4. factor model again, with the hedge fund book

- `10:18:17` ✅ factor model ran in 57.2s: 2307 stocks, 1077 sessions
- `10:18:17` version 1.0.1
- `10:18:17` Value is the biggest style move of the past month: -3.1% (long minus short).
- `10:18:17` Most crowded style: Beta, score 72 of 100 (crowded).
- `10:18:17` The S&P 500's biggest style tilt is Size: +0.32 standard deviations against the whole market (large minus small (log market value)).
- `10:18:17` crowding Beta             72.5 Crowded hf [['2026-03-31', 0.279], ['2026-06-30', 0.095], ['2026-09-30', 0.105]]
- `10:18:17` crowding Quality          49.4 Normal hf [['2026-03-31', -0.438], ['2026-06-30', -0.479], ['2026-09-30', -0.545]]
- `10:18:17` crowding Momentum         40.8 Light hf [['2026-03-31', -0.035], ['2026-06-30', -0.221], ['2026-09-30', -0.092]]
- `10:18:17` crowding Size             40.7 Light hf [['2026-03-31', -1.617], ['2026-06-30', -1.747], ['2026-09-30', -1.863]]
- `10:18:17` crowding Low volatility   40.3 Light hf [['2026-03-31', -0.016], ['2026-06-30', -0.099], ['2026-09-30', -0.127]]
- `10:18:17` crowding Value            33.5 Light hf [['2026-03-31', 0.07], ['2026-06-30', 0.052], ['2026-09-30', 0.058]]

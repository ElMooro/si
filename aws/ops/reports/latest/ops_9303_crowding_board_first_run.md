## 1. deploy and schedule

**Status:** success  
**Duration:** 405.3s  
**Finished:** 2026-12-17T09:14:16+00:00  

## Data

| first | hf_book_quarters | last | months | price_sources | rolling12 | sizes | sp500 | summary | years |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  | {'period': '2026-09-30', 'prior': '2026-06-30', 'funds_followed': 77, 'funds_reported': 77, 'pickers': 55, 'overlap_pct': 4.58, 'overlap_yoy': None, 'top20_share_pct': 24.13, 'top20_share_yoy': -7.27, 'longs_high_or_above': 279, 'shorts_high_or_above': 861, 'most_crowded': ['META', 'AMZN', 'TSM', 'NVDA', 'MSFT'], 'most_at_risk_long': ['W', 'GRAL', 'U', 'CNC', 'CVI'], 'most_at_risk_short': ['ASPI', 'TRON', 'EHMEF', 'INDP', 'VNDA'], 'basket_12m': {'m': '2026-11', 'basket': -1.04, 'bench': 7.25, 'spread': -8.29}, 'next_quarter': None, 'next_quarter_filed': None, 'basket_since': '2014-09'} |  |
|  |  |  |  |  |  |  | {'name': 'S&P 500', 'hf_weight_in_members_pct': 48.7, 'members_on_board': 499, 'members_high_or_above': 44, 'avg_score_members': 49.9, 'most_at_risk': ['CNC', 'TPR', 'CVNA', 'ECHO', 'TWLO', 'FERG', 'Q', 'PSX', 'LUV', 'INCY']} |  |  |
|  |  |  |  |  | [{'m': '2026-09', 'basket': 1.05, 'bench': 14.48, 'spread': -13.42}, {'m': '2026-10', 'basket': -5.69, 'bench': 10.8, 'spread': -16.49}, {'m': '2026-11', 'basket': -1.04, 'bench': 7.25, 'spread': -8.29}] |  |  |  | [{'year': '2021', 'basket': -9.45, 'bench': 27.04, 'spread': -36.48, 'months': 12}, {'year': '2022', 'basket': -48.66, 'bench': -19.48, 'spread': -29.18, 'months': 12}, {'year': '2023', 'basket': 62.01, 'bench': 24.29, 'spread': 37.72, 'months': 12}, {'year': '2024', 'basket': 34.82, 'bench': 23.3, 'spread': 11.52, 'months': 12}, {'year': '2025', 'basket': 22.91, 'bench': 16.35, 'spread': 6.56, 'months': 12}, {'year': '2026', 'basket': -1.76, 'bench': 7.48, 'spread': -9.23, 'months': 11}] |
| {'m': '2014-09', 'basket': -1.66, 'bench': -1.84, 'n': 20, 'q': '2014-06-30', 'g': 0.98338, 'dd': -1.66, 'gb': 0.98162, 'ddb': -1.84} |  | {'m': '2026-11', 'basket': -2.21, 'bench': -3.02, 'n': 19, 'q': '2023-09-30', 'g': 4.18485, 'dd': -8.05, 'gb': 3.65164, 'ddb': -4.45} | 147 | {'fmp': 110, 'cached': 0, 'bars': 0, 'none': 0} |  |  |  |  |  |
|  | ['2014-06-30', '2014-09-30', '2014-12-31', '2015-03-31', '2015-06-30', '2015-09-30', '2015-12-31', '2016-03-31', '2016-06-30', '2016-09-30', '2016-12-31', '2017-03-31', '2017-06-30', '2017-09-30', '2017-12-31', '2018-03-31', '2018-06-30', '2018-09-30', '2018-12-31', '2019-03-31', '2019-06-30', '2019-09-30', '2019-12-31', '2020-03-31', '2020-06-30', '2020-09-30', '2020-12-31', '2021-03-31', '2021-06-30', '2021-09-30', '2021-12-31', '2022-03-31', '2022-06-30', '2022-09-30', '2022-12-31', '2023-03-31', '2023-06-30', '2023-09-30', '2026-09-30'] |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  | {'data/crowding-board.json': 217458, 'data/crowding-board/history.json': 341259, 'data/crowding-board/funds.json': 23633, 'data/crowding-board/hf-book.json': 873085} |  |  |  |

## Log
- `09:07:32` deployed 2026-12-17T08:53:49.000+0000, 3008 MB, 900 s, disk 8192 MB
- `09:07:32` ✅ schedule cron(35 2 * * ? *) ENABLED
- `09:07:33` ✅ bucket schedule manifest: added justhodl-crowding-board-daily
## 2. read the 13F windows, then build

- `09:14:16` round 1: read 45 windows (2013q2_form13f.zip .. harvest-2026-12-01.zip), 0 errors, 0 left
- `09:14:16`   {"seconds": 0.3, "filings": 1, "added": 1, "periods": ["2026-09-30"]}
- `09:14:16`   {"seconds": 13.1, "filings": 94, "added": 93, "periods": ["2023-12-31", "2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31", "2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31", "2026-03-31", "2026-06-30", "2026-09-30"]}
- `09:14:16`   {"seconds": 8.6, "filings": 85, "added": 85, "periods": ["2022-03-31", "2022-06-30", "2022-09-30", "2022-12-31", "2023-03-31", "2023-06-30", "2023-09-30"]}
- `09:14:16` ✅ built 2026-09-30: 55 quarters in 384.7s
## 3. what it says

- `09:14:16` long  W      87.7 Very high {"n": 20, "t10": 1, "owned": 16.37, "exit_days": 47.4, "dn": 18, "dt10": 1, "fee": 0.47}
- `09:14:16` long  GRAL   87.6 Very high {"n": 18, "t10": 2, "owned": 21.74, "exit_days": 64.1, "dn": 17, "dt10": 2, "fee": 0.41}
- `09:14:16` long  U      86.0 Very high {"n": 27, "t10": 3, "owned": 15.93, "exit_days": 35.4, "dn": 25, "dt10": 3, "fee": 0.25}
- `09:14:16` long  CNC    85.9 Very high {"n": 23, "t10": 1, "owned": 12.85, "exit_days": 58.0, "dn": 21, "dt10": 1, "fee": 0.41}
- `09:14:16` long  CVI    85.8 Very high {"n": 15, "t10": 1, "owned": null, "exit_days": 155.8, "dn": 14, "dt10": 1, "fee": 0.41}
- `09:14:16` long  ETSY   85.8 Very high {"n": 22, "t10": 1, "owned": 26.69, "exit_days": 37.1, "dn": 20, "dt10": 1, "fee": 0.28}
- `09:14:16` long  LPLA   84.6 Very high {"n": 24, "t10": 1, "owned": 10.2, "exit_days": 38.7, "dn": 22, "dt10": 1, "fee": 0.38}
- `09:14:16` long  KMX    82.7 Very high {"n": 24, "t10": 1, "owned": 24.47, "exit_days": 72.7, "dn": 22, "dt10": 1, "fee": 0.33}
- `09:14:16` long  CELC   82.5 Very high {"n": 18, "t10": 2, "owned": 30.07, "exit_days": 74.0, "dn": null, "dt10": null, "fee": 0.41}
- `09:14:16` long  TPR    82.3 Very high {"n": 25, "t10": 1, "owned": 10.36, "exit_days": 40.8, "dn": 23, "dt10": 1, "fee": 0.41}
- `09:14:16` long  RVMD   82.2 Very high {"n": 23, "t10": 5, "owned": 15.9, "exit_days": 69.4, "dn": 21, "dt10": 5, "fee": 0.41}
- `09:14:16` long  HHH    82.2 Very high {"n": 14, "t10": 1, "owned": 48.12, "exit_days": 250.8, "dn": 13, "dt10": 1, "fee": 0.35}
- `09:14:16` long  MKSI   81.6 Very high {"n": 27, "t10": 1, "owned": 16.76, "exit_days": 43.6, "dn": 25, "dt10": 1, "fee": 0.28}
- `09:14:16` long  PS     81.0 Very high {"n": 6, "t10": 1, "owned": 46.19, "exit_days": 733.7, "dn": 4, "dt10": 0, "fee": 4.48}
- `09:14:16` long  CVNA   80.3 Very high {"n": 32, "t10": 5, "owned": 8.42, "exit_days": 58.2, "dn": 30, "dt10": 5, "fee": 0.41}
- `09:14:16` short ASPI   96.5 Very high {"short_pct": 23.16, "dtc": 8.2, "fee": 47.04, "n": 5, "parts": {"short": 97.4, "cover_days": 89.0, "borrow": 98.7, "rising": 99.6}}
- `09:14:16` short TRON   95.3 Very high {"short_pct": 23.83, "dtc": 23.1, "fee": 7.25, "n": 3, "parts": {"short": 97.5, "cover_days": 99.3, "borrow": 89.6, "rising": 94.3}}
- `09:14:16` short EHMEF  95.2 Very high {"short_pct": 15.88, "dtc": null, "fee": 16.15, "n": 0, "parts": {"short": 94.4, "borrow": 96.2}}
- `09:14:16` short INDP   93.0 Very high {"short_pct": 26.55, "dtc": 5.3, "fee": 59.05, "n": 5, "parts": {"short": 98.2, "cover_days": 70.8, "borrow": 99.0, "rising": 98.7}}
- `09:14:16` short VNDA   93.0 Very high {"short_pct": 16.85, "dtc": 6.6, "fee": 15.16, "n": 12, "parts": {"short": 95.0, "cover_days": 80.7, "borrow": 95.7, "rising": 98.3}}
- `09:14:16` short PCT    92.9 Very high {"short_pct": 32.54, "dtc": 5.5, "fee": 99.75, "n": 16, "parts": {"short": 98.9, "cover_days": 71.7, "borrow": 99.6, "rising": 95.2}}
- `09:14:16` short ANL    92.3 Very high {"short_pct": 50.53, "dtc": 20.9, "fee": 5.2, "n": 11, "parts": {"short": 99.7, "cover_days": 99.2, "borrow": 87.1, "rising": 79.2}}
- `09:14:16` short CD     91.8 Very high {"short_pct": 6.39, "dtc": 13.3, "fee": 55.8, "n": 0, "parts": {"short": 79.5, "cover_days": 97.3, "borrow": 98.9, "rising": 98.6}}
- `09:14:16` short QTTB   91.5 Very high {"short_pct": 42.49, "dtc": 17.7, "fee": 1.18, "n": 12, "parts": {"short": 99.5, "cover_days": 98.9, "borrow": 70.3, "rising": 96.7}}
- `09:14:16` short SPTX   90.9 Very high {"short_pct": 24.88, "dtc": 14.4, "fee": 4.08, "n": 5, "parts": {"short": 97.8, "cover_days": 98.0, "borrow": 83.5, "rising": 80.6}}
- `09:14:16` funds 77, not found 9: ['GREENLIGHT CAPITAL', 'EMINENCE CAPITAL', 'TYBOURNE CAPITAL', 'MATRIX CAPITAL MANAGEMENT', 'CHILDREN.?S INVESTMENT FUND', 'SUVRETTA CAPITAL', 'VALINOR MANAGEMENT', 'TWO CREEKS CAPITAL', 'EISLER CAPITAL']
- `09:14:16` fund AQR CAPITAL MANAGEMENT LLC quant 4049 top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'MU', 'META']
- `09:14:16` fund CITADEL ADVISORS LLC multi 6397 top ['IVV', 'MSFT', 'NVDA', 'SPY', 'MA', 'AAPL']
- `09:14:16` fund D. E. Shaw & Co., Inc. quant 3378 top ['SPY', 'NVDA', 'INTC', 'GOOGL', 'MSFT', 'AMZN']
- `09:14:16` fund NEUBERGER BERMAN GROUP LLC quant 2239 top ['NVDA', 'MSFT', 'AAPL', 'AMZN', 'GOOGL', 'GOOG']
- `09:14:16` fund TWO SIGMA INVESTMENTS, LP quant 3780 top ['NVDA', 'MSFT', 'AAPL', 'JPM', 'COST', 'AMD']
- `09:14:16` fund MILLENNIUM MANAGEMENT LLC multi 3902 top ['IVV', 'NVDA', 'VOO', 'SPY', 'WBD', 'QQQ']
- `09:14:16` fund MARSHALL WACE, LLP multi 2680 top ['IVV', 'SPY', 'VOO', 'NVDA', 'SPYM', 'AAPL']
- `09:14:16` fund Qube Research & Technologies Ltd quant 2809 top ['WBD', 'NVDA', 'AAPL', 'AMZN', 'META', 'MU']

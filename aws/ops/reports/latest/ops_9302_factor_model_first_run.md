## 1. deploy and schedule

**Status:** success  
**Duration:** 62.9s  
**Finished:** 2026-12-17T08:57:21+00:00  

## Data

| check_vs_french | cov_rows | coverage | exposures_stocks | factors | model_from | model_to | notes | sizes | sp500 |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  | [] | {'data/factor-model.json': 216768, 'data/factor-model/exposures.json': 161991, 'data/factor-model/stocks.json': 1041302, 'data/factor-model/history.json': 202781} |  |
| {'value': {'months': 50, 'corr': 0.593}, 'momentum': {'months': 50, 'corr': 0.827}, 'size': {'months': 50, 'corr': 0.83}, 'quality': {'months': 50, 'corr': 0.322}, 'lowvol': {'months': 50, 'corr': 0.417}, 'beta': {'months': 50, 'corr': 0.863}, 'market': {'months': 50, 'corr': 0.988}} |  | {'value_inputs': 2304, 'quality_inputs': 2305} |  |  | 2022-09-01 | 2026-12-16 |  |  |  |
|  |  |  |  |  |  |  |  |  | {'members': 471, 'held_share': 1.0, 'exposure': {'value': -0.027, 'momentum': -0.037, 'size': 0.323, 'quality': 0.077, 'lowvol': 0.014, 'beta': -0.034}, 'sectors': {'Information Technology': 0.3542, 'Financials': 0.108, 'Health Care': 0.1063, 'Consumer Discretionary': 0.1088, 'Communication Services': 0.103, 'Industrials': 0.0733, 'Consumer Staples': 0.059, 'Energy': 0.0345, 'Utilities': 0.0218, 'Real Estate': 0.0195, 'Materials': 0.0115}, 'vol': 0.1983, 'factor_share': 0.938, 'contrib': {'market': 0.9591, 'sectors': 0.0003, 'value': 0.0004, 'momentum': -0.004, 'size': 0.0049, 'quality': -0.0008, 'lowvol': -0.0006, 'beta': -0.0216}} |
|  | 18 |  | 2307 | 18 |  |  |  |  |  |

## Log
- `08:56:18` deployed 2026-12-17T08:47:15.000+0000, 3008 MB, 900 s
- `08:56:18` ✅ schedule cron(45 3 * * ? *) ENABLED
- `08:56:20` ✅ bucket schedule manifest: added justhodl-factor-model-daily
## 2. run

- `08:57:20` ✅ ran in 58.7s: 2307 stocks, 1077 sessions
## 3. what it says

- `08:57:20` Value is the biggest style move of the past month: -3.1% (long minus short).
- `08:57:20` Most crowded style: Beta, score 71 of 100 (crowded).
- `08:57:20` The S&P 500 leans toward on size (+0.32 standard deviations against the whole market).
- `08:57:20` Market                   1d +1.24% 1m -4.49% ytd +2.07% 1y +2.52% all +77.05% vol 0.1967
- `08:57:20` Information Technology   1d +0.72% 1m +0.55% ytd +16.56% 1y +17.09% all +27.36% vol 0.0955
- `08:57:20` Financials               1d -0.37% 1m -5.58% ytd -14.47% 1y -14.69% all -6.51% vol 0.0892
- `08:57:20` Health Care              1d +0.17% 1m +1.24% ytd +9.64% 1y +8.94% all -2.77% vol 0.1446
- `08:57:20` Consumer Discretionary   1d -0.75% 1m -2.00% ytd -10.39% 1y -11.74% all -17.84% vol 0.1218
- `08:57:20` Communication Services   1d -0.01% 1m +5.76% ytd -12.63% 1y -11.47% all -11.03% vol 0.1318
- `08:57:20` Industrials              1d -1.11% 1m +0.58% ytd -0.77% 1y -1.61% all +17.18% vol 0.0932
- `08:57:20` Consumer Staples         1d -0.10% 1m -1.56% ytd +0.36% 1y -1.18% all -13.57% vol 0.1042
- `08:57:20` Energy                   1d +0.65% 1m -6.14% ytd -8.24% 1y -8.10% all -26.58% vol 0.2382
- `08:57:20` Utilities                1d +0.22% 1m +2.35% ytd -12.88% 1y -12.58% all -12.75% vol 0.1452
- `08:57:20` Real Estate              1d -0.67% 1m +1.91% ytd -6.58% 1y -6.45% all -24.90% vol 0.0994
- `08:57:20` Materials                1d -1.63% 1m -4.07% ytd -7.60% 1y -6.87% all -6.25% vol 0.1493
- `08:57:20` Value                    1d -0.03% 1m -3.10% ytd +4.40% 1y +4.13% all +4.75% vol 0.0368
- `08:57:20` Momentum                 1d +0.66% 1m +1.72% ytd +6.45% 1y +6.74% all +14.91% vol 0.0844
- `08:57:20` Size                     1d -0.07% 1m -0.87% ytd -0.68% 1y -0.40% all +4.14% vol 0.0206
- `08:57:20` Quality                  1d +0.11% 1m -0.19% ytd -1.93% 1y -1.85% all -3.74% vol 0.0235
- `08:57:20` Low volatility           1d +0.28% 1m -0.08% ytd -3.69% 1y -4.00% all -16.89% vol 0.0603
- `08:57:20` Beta                     1d +1.24% 1m +0.51% ytd -1.98% 1y -1.78% all +22.47% vol 0.158
- `08:57:20` crowding Beta             71.1 Crowded parts {"cheapness": 54.7, "together": 88.0, "swings": 100.0, "run": 41.8} raw {"value_spread": -0.875, "comomentum": 0.013, "vol_63d": 0.196, "run_12m": -0.0178, "short_spread_pts": -4.3, "hf_tilt": null} hf []
- `08:57:20` crowding Quality          50.6 Normal parts {"cheapness": 77.4, "together": 16.0, "swings": 86.0, "run": 23.2} raw {"value_spread": 0.58, "comomentum": -0.001, "vol_63d": 0.0224, "run_12m": -0.0185, "short_spread_pts": 4.08, "hf_tilt": null} hf []
- `08:57:20` crowding Low volatility   49.0 Normal parts {"cheapness": 11.3, "together": 70.0, "swings": 72.0, "run": 42.7} raw {"value_spread": 1.23, "comomentum": 0.008, "vol_63d": 0.0534, "run_12m": -0.04, "short_spread_pts": 7.4, "hf_tilt": null} hf []
- `08:57:20` crowding Momentum         44.1 Normal parts {"cheapness": 30.2, "together": 18.0, "swings": 82.0, "run": 46.1} raw {"value_spread": -0.419, "comomentum": 0.003, "vol_63d": 0.0683, "run_12m": 0.0674, "short_spread_pts": 3.44, "hf_tilt": null} hf []
- `08:57:20` crowding Size             42.6 Normal parts {"cheapness": 28.3, "together": 64.0, "swings": 24.0, "run": 54.1} raw {"value_spread": -0.298, "comomentum": 0.001, "vol_63d": 0.0198, "run_12m": -0.0039, "short_spread_pts": 4.9, "hf_tilt": null} hf []
- `08:57:20` crowding Value            40.4 Light parts {"cheapness": 0.0, "together": 70.0, "swings": 40.0, "run": 51.7} raw {"value_spread": 2.503, "comomentum": 0.005, "vol_63d": 0.0345, "run_12m": 0.0413, "short_spread_pts": 5.31, "hf_tilt": null} hf []
- `08:57:20` long market    1996-01..2026-10 file from 1963-07, last years [['2024', 0.24942, 12], ['2025', 0.18567, 12], ['2026', 0.1064, 10]]
- `08:57:20` long value     1996-01..2026-10 file from 1963-07, last years [['2024', -0.06718, 12], ['2025', 0.07012, 12], ['2026', 0.10276, 10]]
- `08:57:20` long momentum  1996-01..2026-10 file from 1926-11, last years [['2024', 0.19915, 12], ['2025', 0.04143, 12], ['2026', 0.07024, 10]]
- `08:57:20` long size      1996-01..2026-10 file from 1963-07, last years [['2024', 0.105, 12], ['2025', 0.06787, 12], ['2026', -0.03359, 10]]
- `08:57:20` long quality   1996-01..2026-10 file from 1963-07, last years [['2024', 0.02687, 12], ['2025', -0.13183, 12], ['2026', -0.10455, 10]]
- `08:57:20` long lowvol    1996-01..2026-10 file from 1963-07, last years [['2024', -0.1782, 12], ['2025', -0.27977, 12], ['2026', -0.39102, 10]]
- `08:57:20` long beta      1996-01..2026-10 file from 1963-07, last years [['2024', 0.77094, 12], ['2025', 0.0223, 12], ['2026', -0.21316, 10]]
- `08:57:21` stocks 2307, first ['AAPL', 'GOOGL', 'MSFT', 'NVDA', 'AMZN', 'META', 'AVGO', 'TSLA', 'LLY', 'WMT', 'MU', 'V']
- `08:57:21` AAPL {"t": "AAPL", "n": "Apple Inc.", "s": 0, "mc": 4745.78, "x": [-0.381, 0.335, 2.757, 1.105, -0.187, -0.568], "sv": 0.3219, "sp": 1, "ld": 1, "tv": 0.383, "fs": 0.294, "rc": [0.225, 0.091, 0.003, 0.014, 0.028, 0.003, 0.002, -0.072], "a": {"1m": [-0.0755, -0.0421, 0.0059, 0.0133, 0.003, -0.0248, -0.0027, 0.0004, -0.004, -0.0244], "3m": [-0.0258, -0.0906, 0.0193, 0.0165, 0.0057, -0.037, 0.0025, -0.0027, 0.0544, 0.0062], "1y": [0.207, 0.0409, 0.1629, -0.0134, -0.0194, -0.0145, -0.0263, 0.0053, 0.0781, -0.0065]}}
- `08:57:21` NVDA {"t": "NVDA", "n": "NVIDIA Corporation", "s": 0, "mc": 2971.05, "x": [-0.268, -0.725, 2.273, 1.521, 0.476, 1.547], "sv": 0.4611, "sp": 1, "ld": 1, "tv": 0.6387, "fs": 0.479, "rc": [0.198, 0.051, 0.001, -0.018, 0.009, -0.003, -0.004, 0.243], "a": {"1m": [-0.1712, -0.0421, 0.0059, 0.0115, -0.0, -0.0227, -0.0024, 0.0005, 0.0105, -0.1323], "3m": [-0.4951, -0.0906, 0.0193, 0.0146, 0.0026, -0.0352, 0.0035, 0.011, -0.0526, -0.3676], "1y": [-0.2215, 0.0409, 0.1629, -0.0186, 0.0543, -0.0117, -0.03, -0.0168, 0.0403, -0.4427]}}
- `08:57:21` JPM {"t": "JPM", "n": "JPMorgan Chase & Co.", "s": 1, "mc": 775.46, "x": [-0.126, -0.224, 0.883, 0.527, 0.614, -0.35], "sv": 0.1565, "sp": 1, "ld": 1, "tv": 0.2284, "fs": 0.53, "rc": [0.494, 0.117, 0.001, -0.0, 0.01, 0.003, -0.009, -0.085], "a": {"1m": [-0.1442, -0.0421, -0.0571, 0.0045, -0.0025, -0.0081, -0.0005, -0.0005, -0.0024, -0.0355], "3m": [-0.1721, -0.0906, -0.0752, 0.0057, 0.0065, -0.0117, 0.0012, 0.0097, 0.0414, -0.0591], "1y": [-0.0661, 0.0409, -0.1545, 0.0072, 0.0172, -0.0005, -0.0073, -0.0207, 0.0415, 0.0101]}}
- `08:57:21` XOM {"t": "XOM", "n": "Exxonmobil Holdings Corporation", "s": 7, "mc": 599.24, "x": [0.453, 0.607, 0.616, -0.689, -0.859, -1.67], "sv": 0.1796, "sp": 1, "ld": 1, "tv": 0.3108, "fs": 0.666, "rc": [0.015, 0.522, 0.003, 0.045, 0.011, 0.009, 0.017, 0.044], "a": {"1m": [-0.1241, -0.0421, -0.0613, -0.0227, 0.0134, -0.006, 0.0016, 0.0006, -0.0119, 0.0043], "3m": [-0.0964, -0.0906, -0.174, -0.0283, 0.005, -0.0086, -0.0016, -0.0169, 0.1612, 0.0574], "1y": [0.2603, 0.0409, -0.0556, 0.0377, 0.0107, -0.0008, 0.0159, 0.0261, 0.0796, 0.1058]}}
- `08:57:21` BRK.B missing
- `08:57:21` TSLA {"t": "TSLA", "n": "Tesla, Inc.", "s": 3, "mc": 1437.06, "x": [-0.486, -1.017, 1.521, -0.814, 0.499, 1.181], "sv": 0.3993, "sp": 1, "ld": 1, "tv": 0.5223, "fs": 0.416, "rc": [0.217, 0.011, 0.0, -0.006, 0.004, 0.002, -0.001, 0.188], "a": {"1m": [-0.0236, -0.0421, -0.0195, 0.0162, -0.0117, -0.0139, 0.0016, -0.0004, 0.0088, 0.0375], "3m": [0.031, -0.0906, 0.0564, 0.0199, 0.0201, -0.0202, -0.0015, 0.0111, -0.0943, 0.1299], "1y": [-0.1498, 0.0409, -0.118, -0.0195, -0.0203, -0.0082, 0.0136, -0.0196, 0.0599, -0.0785]}}

## 1. inputs and deploy

**Status:** success  
**Duration:** 569.4s  
**Finished:** 2026-12-19T14:49:57+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `14:40:28` ✅ combined score history is published
- `14:47:30` deployed 2026-12-19T14:47:15.000+0000
- `14:47:30` ✅ portfolio builder 1.1.0 is deployed
## 2. run

- `14:49:57` ✅ portfolio builder 1.1.0 wrote data/portfolio-builder.json
- `14:49:57` spx          from 1996-01 all cagr 0.10213 sharpe 0.56614 mdd -0.5078 | 1996-2010 cagr 0.06667 sharpe 0.28796 mdd -0.5078 | 2011+ cagr 0.13663 sharpe 0.87504 mdd -0.23928
- `14:49:57` sixty40      from 1996-01 all cagr 0.08086 sharpe 0.63954 mdd -0.29487 | 1996-2010 cagr 0.06933 sharpe 0.42241 mdd -0.29487 | 2011+ cagr 0.09183 sharpe 0.86382 mdd -0.20525
- `14:49:57` bl_balanced  from 1996-01 all cagr 0.0858 sharpe 0.67672 mdd -0.25017 | 1996-2010 cagr 0.09021 sharpe 0.65442 mdd -0.25017 | 2011+ cagr 0.08165 sharpe 0.69547 mdd -0.2281
- `14:49:57` bl_growth    from 1996-01 all cagr 0.10137 sharpe 0.72113 mdd -0.25652 | 1996-2010 cagr 0.09792 sharpe 0.6963 mdd -0.25652 | 2011+ cagr 0.10462 sharpe 0.74731 mdd -0.25524
- `14:49:57` bl_cautious  from 1996-01 all cagr 0.06456 sharpe 0.64372 mdd -0.16092 | 1996-2010 cagr 0.07352 sharpe 0.61383 mdd -0.16092 | 2011+ cagr 0.05618 sharpe 0.67716 mdd -0.15413
- `14:49:57` bl_hedged    from 1996-01 all cagr 0.09384 sharpe 0.71803 mdd -0.21833 | 1996-2010 cagr 0.09892 sharpe 0.72489 mdd -0.21183 | 2011+ cagr 0.08907 sharpe 0.71302 mdd -0.21833
- `14:49:57` bl_score     from 1996-01 all cagr 0.0986 sharpe 0.84913 mdd -0.17929 | 1996-2010 cagr 0.10281 sharpe 0.81638 mdd -0.10706 | 2011+ cagr 0.09465 sharpe 0.87708 mdd -0.17929
- `14:49:57` erc          from 1996-01 all cagr 0.06883 sharpe 0.63957 mdd -0.1898 | 1996-2010 cagr 0.07629 sharpe 0.62509 mdd -0.15835 | 2011+ cagr 0.06185 sharpe 0.65156 mdd -0.1898
- `14:49:57` hrp          from 1996-01 all cagr 0.0581 sharpe 0.54929 mdd -0.1737 | 1996-2010 cagr 0.07239 sharpe 0.59671 mdd -0.1373 | 2011+ cagr 0.04481 sharpe 0.49944 mdd -0.1737
- `14:49:57` invvol       from 1996-01 all cagr 0.0682 sharpe 0.61216 mdd -0.19267 | 1996-2010 cagr 0.07654 sharpe 0.60586 mdd -0.19267 | 2011+ cagr 0.06041 sharpe 0.61659 mdd -0.19166
- `14:49:57` equal        from 1996-01 all cagr 0.09693 sharpe 0.69654 mdd -0.31212 | 1996-2010 cagr 0.07727 sharpe 0.50571 mdd -0.31212 | 2011+ cagr 0.11578 sharpe 0.84892 mdd -0.22411
- `14:49:57` equilibrium  from 1996-01 all cagr 0.07359 sharpe 0.526 mdd -0.41736 | 1996-2010 cagr 0.06476 sharpe 0.35806 mdd -0.41736 | 2011+ cagr 0.08197 sharpe 0.69371 mdd -0.21843
- `14:49:57` score view model: {"fit": {"b": [0.099511, 0.145607], "t": [5.8231, 4.5674], "n": 3794}, "views": [{"s": "SPY", "q": 0.0331, "score": 36.9}, {"s": "QQQ", "q": 0.037, "score": 33.2}, {"s": "IWM", "q": 0.0391, "score": 34.5}, {"s": "EFA", "q": 0.0294, "score": 34.7}, {"s": "EEM", "q": 0.0297, "score": 32.1}, {"s": "VNQ", "q": 0.0627, "score": 48.5}, {"s": "IEF", "q": -0.0, "score": 15.8}, {"s": "TLT", "q": 0.0025, "score": 17.5}, {"s": "TIP", "q": 0.0005, "score": 16.7}, {"s": "LQD", "q": -0.0002, "score": 15.6}, {"s": "HYG", "q": 0.0002, "score": 16.1}, {"s": "GLD", "q": -0.0058, "score": 12.6}, {"s": "DBC", "q": 0.0511, "score": 44.4}, {"s": "BTCUSD", "q": 0.0053, "score": 16.8}], "confidence": 1.5, "note": "The combined score's tool weights were set on 1996-2010, so this method is judged on 2011 onward only."}
- `14:49:57` today bl_score: {"SPY": 0.184, "QQQ": 0.0155, "IWM": 0.1028, "EFA": 0.0752, "EEM": 0.1771, "VNQ": 0.0485, "DBC": 0.15, "BTCUSD": 0.0033} cash 0.2436 vol 0.1 mix {"stocks": 0.6031, "bonds": 0.0, "credit": 0.0, "real": 0.15, "crypto": 0.0033, "cash": 0.2436}
- `14:49:57` today erc: {"SPY": 0.0526, "QQQ": 0.0438, "IWM": 0.0428, "EFA": 0.052, "EEM": 0.0509, "VNQ": 0.0448, "IEF": 0.12, "TLT": 0.0633, "TIP": 0.1359, "LQD": 0.0846, "HYG": 0.1056, "GLD": 0.071, "DBC": 0.1087, "BTCUSD": 0.0238} cash 0.0 vol 0.0954 mix {"stocks": 0.287, "bonds": 0.3192, "credit": 0.1902, "real": 0.1798, "crypto": 0.0238, "cash": 0.0}
- `14:49:57` ✅ score and risk parity methods in the backtest
- `14:49:57` ✅ score view model fitted
- `14:49:57` ✅ portfolio builder 1.1.0 published with risk parity and score views

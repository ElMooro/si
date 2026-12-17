## 1. code

**Status:** success  
**Duration:** 167.6s  
**Finished:** 2026-12-17T07:56:39+00:00  

## Log
- `07:53:52` zip 1328877 bytes
- `07:53:58` ✅ 1.0.1 code in place (2026-12-17T07:53:53.000+0000)
## 2. run

- `07:56:39` log: REPORT RequestId: a2e0c5cb-eb89-42b3-a2e6-a16220123187	Duration: 147878.11 ms	Billed Duration: 148165 ms	Memory Size: 1536 MB	Max Memory Used: 153 MB	Init Duration: 286.10 ms	
XRAY TraceId: 1-6b239516-5512b4d13ce13d3d21cdc294	SegmentId: 224b7f016e41e025	Sampled: true
- `07:56:39` state: {"engine": "justhodl-portfolio-builder", "version": "1.0.1", "at": "2026-12-17T07:56:26+00:00", "as_of": "2026-11", "elapsed_seconds": 147.8, "sources": {"SPY": "fmp", "QQQ": "fmp", "IWM": "fmp", "EFA": "fmp", "EEM": "fmp", "VNQ": "fmp", "IEF": "fmp", "TLT": "fmp", "TIP": "fmp", "LQD": "fmp", "HYG": "fmp", "GLD": "fmp", "DBC": "fmp", "BTCUSD": "fmp", "GCUSD": "fmp"}}
- `07:56:39` ✅ the engine wrote its state
## 3. what it wrote

- `07:56:39` as of 2026-11, elapsed 147.7 s, rf 0.0399
- `07:56:39` ✅ version 1.0.1
- `07:56:39` ✅ today's portfolio decided at the last complete month: 2026-11 (backtest ends 2026-11)
- `07:56:39` fred points: {"BAMLCC0A0CMTRIV": 785, "BAMLH0A0HYM2": 785, "BAMLHYH0A0HYM2TRIV": 785, "DCOILWTICO": 8623, "DGS10": 9264, "DGS20": 8305, "DGS7": 9264, "DTB3": 9264, "DTWEXBGS": 5250}
- `07:56:39` SPY from 1993-02 real 1993-02 built 0 months null source fmp
- `07:56:39` QQQ from 1999-04 real 1999-04 built 0 months null source fmp
- `07:56:39` IWM from 2000-06 real 2000-06 built 0 months null source fmp
- `07:56:39` EFA from 2001-09 real 2001-09 built 0 months null source fmp
- `07:56:39` EEM from 2003-05 real 2003-05 built 0 months null source fmp
- `07:56:39` VNQ from 2004-10 real 2004-10 built 0 months null source fmp
- `07:56:39` IEF from 1990-01 real 2002-08 built 151 months {"months": 60, "from": "2002-08", "to": "2007-07", "corr": 0.9943, "tracking_error": 0.0088, "gap_yearly": 0.0083} source fmp
- `07:56:39` TLT from 1993-11 real 2002-08 built 105 months {"months": 60, "from": "2002-08", "to": "2007-07", "corr": 0.9968, "tracking_error": 0.0084, "gap_yearly": 0.0039} source fmp
- `07:56:39` TIP from 2004-01 real 2004-01 built 0 months null source fmp
- `07:56:39` LQD from 2002-08 real 2002-08 built 0 months {"months": 35, "from": "2024-01", "to": "2026-11", "corr": 0.9921, "tracking_error": 0.0147, "gap_yearly": -0.0079} source fmp
- `07:56:39` HYG from 2007-05 real 2007-05 built 0 months {"months": 35, "from": "2024-01", "to": "2026-11", "corr": 0.9741, "tracking_error": 0.0088, "gap_yearly": 0.0038} source fmp
- `07:56:39` GLD from 1990-02 real 2004-12 built 178 months {"months": 60, "from": "2004-12", "to": "2009-11", "corr": 0.9906, "tracking_error": 0.0286, "gap_yearly": -0.0017} source fmp
- `07:56:39` DBC from 2006-03 real 2006-03 built 0 months null source fmp
- `07:56:39` BTCUSD from 2009-11 real 2009-11 built 0 months null source fmp
- `07:56:39` CASH from 1989-12 real None built 0 months null source None
- `07:56:39` ✅ backtest starts 1996-01, ends 2026-11 (371 months)
- `07:56:39` ✅ S&P 500 fund 2008 -36.8% (SPY's was about -36.8%)
- `07:56:39` S&P 500 years: 1996 +22.4%, 1997 +33.5%, 1998 +28.7%, 1999 +20.4%, 2000 -9.8%, 2001 -11.8%, 2002 -21.6%, 2003 +28.2%, 2004 +10.7%, 2005 +4.8%, 2006 +15.8%, 2007 +5.1%, 2008 -36.8%, 2009 +26.4%, 2010 +15.1%, 2011 +1.9%, 2012 +16.0%, 2013 +32.3%, 2014 +13.5%, 2015 +1.2%, 2016 +12.0%, 2017 +21.7%, 2018 -4.6%, 2019 +31.2%, 2020 +18.3%, 2021 +28.7%, 2022 -18.2%, 2023 +26.2%, 2024 +24.9%, 2025 +17.7%, 2026 +8.3%
- `07:56:39` method                                            CAGR    vol Sharpe   worst  worstY 1996-10  11-26   turn
- `07:56:39` S&P 500                                         +10.2%   15.2   0.57  -50.8%  -36.8%   +6.7% +13.7%   0.02
- `07:56:39`    2008 by class: {"costs": 0.0, "stocks": -0.4288, "cash": 0.0, "compounding": 0.0608}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.5079, "rec": "2012-03"}, {"peak": "2000-08", "bottom": "2002-09", "depth": -0.4472, "rec": "2006-11"}]
- `07:56:39` 60/40 (S&P 500 + Treasuries 7-10y)               +8.1%    9.2   0.64  -29.5%  -18.0%   +6.9%  +9.2%   0.12
- `07:56:39`    2008 by class: {"costs": -0.0004, "stocks": -0.2573, "bonds": 0.0681, "cash": 0.0, "compounding": 0.0091}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.295, "rec": "2010-10"}, {"peak": "2000-08", "bottom": "2002-09", "depth": -0.2103, "rec": "2004-02"}]
- `07:56:39` Black-Litterman, balanced                        +8.6%    9.4   0.68  -25.0%  -20.5%   +9.0%  +8.2%   0.80
- `07:56:39`    2008 by class: {"costs": -0.0023, "stocks": -0.2144, "bonds": 0.1188, "real": -0.0116, "cash": 0.0001, "credit": -0.0003, "compounding": -0.0055}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.2505, "rec": "2011-08"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2281, "rec": "2024-09"}]
- `07:56:39` Black-Litterman, growth                         +10.1%   11.0   0.72  -25.7%  -23.5%   +9.8% +10.5%   0.85
- `07:56:39`    2008 by class: {"costs": -0.0024, "stocks": -0.2207, "bonds": 0.1182, "real": -0.0104, "cash": 0.0001, "credit": -0.0003, "compounding": -0.0053}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.2568, "rec": "2011-02"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2553, "rec": "2024-07"}]
- `07:56:39` Black-Litterman, cautious                        +6.5%    6.4   0.64  -16.1%  -13.4%   +7.3%  +5.6%   0.62
- `07:56:39`    2008 by class: {"costs": -0.0022, "stocks": -0.1304, "bonds": 0.1342, "credit": -0.0003, "real": -0.0267, "cash": 0.0001, "compounding": -0.0073}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.1613, "rec": "2010-08"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.1541, "rec": "2024-11"}]
- `07:56:39` Black-Litterman growth + index hedge             +9.4%   10.0   0.72  -21.8%  -21.8%   +9.9%  +8.9%   1.04
- `07:56:39`    2008 by class: {"costs": -0.0036, "stocks": -0.191, "bonds": 0.1154, "real": -0.0195, "cash": 0.0001, "hedge": 0.0409, "credit": -0.0002, "compounding": -0.0098}; worst falls: [{"peak": "2021-12", "bottom": "2022-12", "depth": -0.2184, "rec": "2024-09"}, {"peak": "2007-10", "bottom": "2008-10", "depth": -0.212, "rec": "2010-04"}]
- `07:56:39` Hierarchical risk parity                         +5.8%    6.4   0.55  -17.4%  -14.7%   +7.2%  +4.5%   0.33
- `07:56:39`    2008 by class: {"costs": -0.001, "stocks": -0.0701, "bonds": 0.0768, "credit": -0.0086, "real": 0.0007, "cash": 0.0, "compounding": -0.0088}; worst falls: [{"peak": "2021-12", "bottom": "2022-09", "depth": -0.1737, "rec": "2025-02"}, {"peak": "2008-03", "bottom": "2008-10", "depth": -0.1373, "rec": "2009-09"}]
- `07:56:39` Inverse volatility                               +6.8%    7.4   0.61  -19.3%  -15.7%   +7.7%  +6.0%   0.19
- `07:56:39`    2008 by class: {"costs": -0.0005, "stocks": -0.1557, "bonds": 0.0642, "credit": 0.0026, "real": 0.0047, "cash": 0.0, "compounding": -0.0067}; worst falls: [{"peak": "2008-05", "bottom": "2009-02", "depth": -0.1927, "rec": "2009-09"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.1917, "rec": "2024-07"}]
- `07:56:39` Equal weight                                     +9.7%   10.8   0.70  -31.2%  -18.9%   +7.7% +11.6%   0.24
- `07:56:39`    2008 by class: {"costs": -0.0005, "stocks": -0.2455, "bonds": 0.0441, "credit": 0.0037, "real": 0.0081, "cash": 0.0, "compounding": 0.0016}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.3122, "rec": "2010-04"}, {"peak": "2021-10", "bottom": "2022-09", "depth": -0.2241, "rec": "2024-03"}]
- `07:56:39` Market weights (no views)                        +7.4%   10.1   0.53  -41.7%  -30.9%   +6.5%  +8.2%   0.19
- `07:56:39`    2008 by class: {"costs": -0.0006, "stocks": -0.3748, "bonds": 0.0246, "real": 0.0068, "cash": 0.0002, "credit": 0.0013, "compounding": 0.0336}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.4175, "rec": "2013-10"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2184, "rec": "2024-06"}]
## 4. rebalancing (balanced portfolio)

- `07:56:39` Every month                CAGR +8.6% worst -25.0% turnover 0.80 costs 0.17% trades/yr 12.0
- `07:56:39` Every quarter              CAGR +8.4% worst -24.6% turnover 0.61 costs 0.13% trades/yr 4.01
- `07:56:39` Once a year                CAGR +8.9% worst -30.2% turnover 0.32 costs 0.07% trades/yr 1.0
- `07:56:39` Drift band 5 pts or 25%    CAGR +8.5% worst -25.8% turnover 0.76 costs 0.16% trades/yr 8.57
- `07:56:39` Drift band 10 pts or 35%   CAGR +8.6% worst -25.3% turnover 0.73 costs 0.15% trades/yr 7.6
## 5. views and today

- `07:56:39` view model: {"fit": {"b": [0.085981, 0.010269, 0.046603], "t": [4.8052, 0.5757, 2.327], "n": 4264}, "record": {"views": 3894, "months": 371, "hit_rate": 0.5403, "ic": 0.0897, "ic_t": 3.322, "top_minus_bottom_yearly": 0.1193}}
- `07:56:39` funds today: ['SPY', 'QQQ', 'IWM', 'EFA', 'EEM', 'VNQ', 'IEF', 'TLT', 'TIP', 'LQD', 'HYG', 'GLD', 'DBC', 'BTCUSD']; shrink 0.1787; S&P 500 below trend False; picker null
- `07:56:39` views: [{"s": "SPY", "q": 0.0743, "mom": 0.5207, "trend": 1.0, "omega": 0.001026}, {"s": "QQQ", "q": 0.0318, "mom": 0.3942, "trend": -1.0, "omega": 0.001896}, {"s": "IWM", "q": 0.0318, "mom": 0.4674, "trend": -1.0, "omega": 0.001839}, {"s": "EFA", "q": 0.0241, "mom": 0.5578, "trend": -1.0, "omega": 0.001012}, {"s": "EEM", "q": 0.0285, "mom": 0.5964, "trend": -1.0, "omega": 0.001392}, {"s": "VNQ", "q": 0.0885, "mom": 0.1685, "trend": 1.0, "omega": 0.001547}, {"s": "IEF", "q": 0.0086, "mom": -0.7307, "trend": -1.0, "omega": 0.000253}, {"s": "TLT", "q": 0.0171, "mom": -0.582, "trend": -1.0, "omega": 0.000919}, {"s": "TIP", "q": 0.0072, "mom": -0.5735, "trend": -1.0, "omega": 0.00016}, {"s": "LQD", "q": 0.0113, "mom": -0.6035, "trend": -1.0, "omega": 0.000406}, {"s": "HYG", "q": 0.0097, "mom": -0.3194, "trend": -1.0, "omega": 0.00025}, {"s": "GLD", "q": 0.0204, "mom": -0.6339, "trend": -1.0, "omega": 0.001372}, {"s": "DBC", "q": 0.0405, "mom": 2.5844, "trend": -1.0, "omega": 0.001369}, {"s": "BTCUSD", "q": 0.0683, "mom": -0.3153, "trend": -1.0, "omega": 0.012715}]
- `07:56:39` ✅ bl_cautious inside caps
- `07:56:39` bl_cautious: exp +5.7% vol +6.0% sharpe 0.2803 beta 0.3263 cash 0.3 w {"SPY": 0.0854, "QQQ": 0.019, "IWM": 0.0229, "EEM": 0.033, "VNQ": 0.0233, "IEF": 0.1026, "TIP": 0.13, "HYG": 0.1295, "GLD": 0.0034, "DBC": 0.1463, "BTCUSD": 0.0047} mix {"stocks": 0.1836, "bonds": 0.2326, "credit": 0.1295, "real": 0.1497, "crypto": 0.0047, "cash": 0.3}
- `07:56:39` ✅ bl_balanced inside caps
- `07:56:39` bl_balanced: exp +6.9% vol +10.0% sharpe 0.2898 beta 0.5945 cash 0.241 w {"SPY": 0.1676, "QQQ": 0.0309, "IWM": 0.0875, "EFA": 0.0888, "EEM": 0.1206, "VNQ": 0.0452, "HYG": 0.0408, "DBC": 0.15, "BTCUSD": 0.0276} mix {"stocks": 0.5406, "bonds": 0.0, "credit": 0.0408, "real": 0.15, "crypto": 0.0276, "cash": 0.241}
- `07:56:39` ✅ bl_growth inside caps
- `07:56:39` bl_growth: exp +8.0% vol +14.0% sharpe 0.2828 beta 0.8453 cash 0.0058 w {"SPY": 0.1459, "QQQ": 0.0842, "IWM": 0.1458, "EFA": 0.1588, "EEM": 0.1874, "VNQ": 0.0879, "DBC": 0.15, "BTCUSD": 0.0342} mix {"stocks": 0.81, "bonds": 0.0, "credit": 0.0, "real": 0.15, "crypto": 0.0342, "cash": 0.0058}
- `07:56:39` ✅ hrp inside caps
- `07:56:39` hrp: exp +6.0% vol +8.2% sharpe 0.2456 beta 0.4464 cash 0.0 w {"SPY": 0.0373, "QQQ": 0.0394, "IWM": 0.0208, "EFA": 0.0328, "EEM": 0.0313, "VNQ": 0.0282, "IEF": 0.1244, "TLT": 0.0342, "TIP": 0.2731, "LQD": 0.1077, "HYG": 0.1332, "GLD": 0.0608, "DBC": 0.0704, "BTCUSD": 0.0066} mix {"stocks": 0.1898, "bonds": 0.4317, "credit": 0.2409, "real": 0.1311, "crypto": 0.0066, "cash": 0.0}
- `07:56:39` ✅ invvol inside caps
- `07:56:39` invvol: exp +6.4% vol +9.6% sharpe 0.254 beta 0.5523 cash 0.0 w {"SPY": 0.061, "QQQ": 0.0449, "IWM": 0.0456, "EFA": 0.0614, "EEM": 0.0524, "VNQ": 0.0497, "IEF": 0.1229, "TLT": 0.0644, "TIP": 0.1544, "LQD": 0.097, "HYG": 0.1237, "GLD": 0.0527, "DBC": 0.0528, "BTCUSD": 0.0173} mix {"stocks": 0.3148, "bonds": 0.3417, "credit": 0.2206, "real": 0.1055, "crypto": 0.0173, "cash": 0.0}
- `07:56:39` ✅ equal inside caps
- `07:56:39` equal: exp +7.1% vol +11.7% sharpe 0.2636 beta 0.6788 cash 0.0 w {"SPY": 0.0731, "QQQ": 0.0731, "IWM": 0.0731, "EFA": 0.0731, "EEM": 0.0731, "VNQ": 0.0731, "IEF": 0.0731, "TLT": 0.0731, "TIP": 0.0731, "LQD": 0.0731, "HYG": 0.0731, "GLD": 0.0731, "DBC": 0.0731, "BTCUSD": 0.05} mix {"stocks": 0.4385, "bonds": 0.2192, "credit": 0.1462, "real": 0.1462, "crypto": 0.05, "cash": 0.0}
- `07:56:39` ✅ equilibrium inside caps
- `07:56:39` equilibrium: exp +6.7% vol +10.0% sharpe 0.268 beta 0.6107 cash 0.1576 w {"SPY": 0.2666, "QQQ": 0.0051, "IWM": 0.0286, "EFA": 0.1413, "EEM": 0.0542, "VNQ": 0.0212, "IEF": 0.0718, "TLT": 0.0766, "TIP": 0.0261, "LQD": 0.0748, "HYG": 0.0292, "GLD": 0.0292, "DBC": 0.009, "BTCUSD": 0.0088} mix {"stocks": 0.517, "bonds": 0.1744, "credit": 0.104, "real": 0.0382, "crypto": 0.0088, "cash": 0.1576}
- `07:56:39` hedge: {"bl_growth": [{"target_beta": 0.5, "share": 0.1871, "dollars": 18712}, {"target_beta": 0.3, "share": 0.2955, "dollars": 29551}, {"target_beta": 0.0, "share": 0.4581, "dollars": 45808}], "bl_balanced": [{"target_beta": 0.5, "share": 0.0593, "dollars": 5927}, {"target_beta": 0.3, "share": 0.1847, "dollars": 18470}, {"target_beta": 0.0, "share": 0.3728, "dollars": 37284}]}
- `07:56:39` 0 problem(s)

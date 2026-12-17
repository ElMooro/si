## 1. deploy and schedule

**Status:** success  
**Duration:** 124.4s  
**Finished:** 2026-12-17T07:40:38+00:00  

## Log
- `07:38:34` deployed 2026-12-17T07:34:56.000+0000, 1536 MB, 900 s
- `07:38:34` ✅ the engine is deployed
- `07:38:35` ✅ schedule cron(45 23 * * ? *) ENABLED
- `07:38:36` ✅ bucket schedule manifest: added justhodl-portfolio-builder-daily (backup in the private bucket)
## 2. run

- `07:40:38` log: REPORT RequestId: f4165088-f18e-4819-998a-1bba094e2af3	Duration: 107612.30 ms	Billed Duration: 107949 ms	Memory Size: 1536 MB	Max Memory Used: 153 MB	Init Duration: 335.87 ms	
XRAY TraceId: 1-6b23917c-5ffd1cbf01b6c5f80e2329d1	SegmentId: 30fb83e33a4558ba	Sampled: true
- `07:40:38` state: {"engine": "justhodl-portfolio-builder", "version": "1.0.0", "at": "2026-12-17T07:40:24+00:00", "as_of": "2026-10", "elapsed_seconds": 107.6, "sources": {"SPY": "fmp", "QQQ": "fmp", "IWM": "fmp", "EFA": "fmp", "EEM": "fmp", "VNQ": "fmp", "IEF": "fmp", "TLT": "fmp", "TIP": "fmp", "LQD": "fmp", "HYG": "fmp", "GLD": "fmp", "DBC": "fmp", "BTCUSD": "fmp", "GCUSD": "fmp"}}
- `07:40:38` ✅ the engine wrote its state
## 3. what it wrote

- `07:40:38` as of 2026-10, elapsed 107.5 s, rf 0.0403
- `07:40:38` fred points: {"BAMLCC0A0CMTRIV": 785, "BAMLH0A0HYM2": 785, "BAMLHYH0A0HYM2TRIV": 785, "DCOILWTICO": 8623, "DGS10": 9264, "DGS20": 8305, "DGS7": 9264, "DTB3": 9264, "DTWEXBGS": 5250}
- `07:40:38` SPY from 1993-02 real 1993-02 built 0 months null source fmp
- `07:40:38` QQQ from 1999-04 real 1999-04 built 0 months null source fmp
- `07:40:38` IWM from 2000-06 real 2000-06 built 0 months null source fmp
- `07:40:38` EFA from 2001-09 real 2001-09 built 0 months null source fmp
- `07:40:38` EEM from 2003-05 real 2003-05 built 0 months null source fmp
- `07:40:38` VNQ from 2004-10 real 2004-10 built 0 months null source fmp
- `07:40:38` IEF from 1990-01 real 2002-08 built 151 months {"months": 60, "from": "2002-08", "to": "2007-07", "corr": 0.9943, "tracking_error": 0.0088, "gap_yearly": 0.0083} source fmp
- `07:40:38` TLT from 1993-11 real 2002-08 built 105 months {"months": 60, "from": "2002-08", "to": "2007-07", "corr": 0.9968, "tracking_error": 0.0084, "gap_yearly": 0.0039} source fmp
- `07:40:38` TIP from 2004-01 real 2004-01 built 0 months null source fmp
- `07:40:38` LQD from 2002-08 real 2002-08 built 0 months {"months": 35, "from": "2024-01", "to": "2026-11", "corr": 0.9921, "tracking_error": 0.0147, "gap_yearly": -0.0079} source fmp
- `07:40:38` HYG from 2007-05 real 2007-05 built 0 months {"months": 35, "from": "2024-01", "to": "2026-11", "corr": 0.9741, "tracking_error": 0.0088, "gap_yearly": 0.0038} source fmp
- `07:40:38` GLD from 1990-02 real 2004-12 built 178 months {"months": 60, "from": "2004-12", "to": "2009-11", "corr": 0.9906, "tracking_error": 0.0286, "gap_yearly": -0.0017} source fmp
- `07:40:38` DBC from 2006-03 real 2006-03 built 0 months null source fmp
- `07:40:38` BTCUSD from 2009-11 real 2009-11 built 0 months null source fmp
- `07:40:38` CASH from 1989-12 real None built 0 months null source None
- `07:40:38` ✅ backtest starts 1996-01, ends 2026-11 (371 months)
- `07:40:38` ✅ S&P 500 fund 2008 -36.8% (SPY's was about -36.8%)
- `07:40:38` S&P 500 years: 1996 +22.4%, 1997 +33.5%, 1998 +28.7%, 1999 +20.4%, 2000 -9.8%, 2001 -11.8%, 2002 -21.6%, 2003 +28.2%, 2004 +10.7%, 2005 +4.8%, 2006 +15.8%, 2007 +5.1%, 2008 -36.8%, 2009 +26.4%, 2010 +15.1%, 2011 +1.9%, 2012 +16.0%, 2013 +32.3%, 2014 +13.5%, 2015 +1.2%, 2016 +12.0%, 2017 +21.7%, 2018 -4.6%, 2019 +31.2%, 2020 +18.3%, 2021 +28.7%, 2022 -18.2%, 2023 +26.2%, 2024 +24.9%, 2025 +17.7%, 2026 +8.3%
- `07:40:38` method                                            CAGR    vol Sharpe   worst  worstY 1996-10  11-26   turn
- `07:40:38` S&P 500                                         +10.2%   15.2   0.57  -50.8%  -36.8%   +6.7% +13.7%   0.02
- `07:40:38`    2008 by class: {"costs": 0.0, "stocks": -0.4288, "cash": 0.0, "compounding": 0.0608}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.5079, "rec": "2012-03"}, {"peak": "2000-08", "bottom": "2002-09", "depth": -0.4472, "rec": "2006-11"}]
- `07:40:38` 60/40 (S&P 500 + Treasuries 7-10y)               +8.1%    9.2   0.64  -29.5%  -18.0%   +6.9%  +9.2%   0.12
- `07:40:38`    2008 by class: {"costs": -0.0004, "stocks": -0.2573, "bonds": 0.0681, "cash": 0.0, "compounding": 0.0091}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.295, "rec": "2010-10"}, {"peak": "2000-08", "bottom": "2002-09", "depth": -0.2103, "rec": "2004-02"}]
- `07:40:38` Black-Litterman, balanced                        +8.6%    9.4   0.68  -25.0%  -20.5%   +9.0%  +8.2%   0.80
- `07:40:38`    2008 by class: {"costs": -0.0023, "stocks": -0.2144, "bonds": 0.1188, "real": -0.0116, "cash": 0.0001, "credit": -0.0003, "compounding": -0.0055}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.2505, "rec": "2011-08"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2281, "rec": "2024-09"}]
- `07:40:38` Black-Litterman, growth                         +10.1%   11.0   0.72  -25.7%  -23.5%   +9.8% +10.5%   0.85
- `07:40:38`    2008 by class: {"costs": -0.0024, "stocks": -0.2207, "bonds": 0.1182, "real": -0.0104, "cash": 0.0001, "credit": -0.0003, "compounding": -0.0053}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.2568, "rec": "2011-02"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2553, "rec": "2024-07"}]
- `07:40:38` Black-Litterman, cautious                        +6.5%    6.4   0.64  -16.1%  -13.4%   +7.3%  +5.6%   0.62
- `07:40:38`    2008 by class: {"costs": -0.0022, "stocks": -0.1304, "bonds": 0.1342, "credit": -0.0003, "real": -0.0267, "cash": 0.0001, "compounding": -0.0073}; worst falls: [{"peak": "2007-10", "bottom": "2008-10", "depth": -0.1613, "rec": "2010-08"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.1541, "rec": "2024-11"}]
- `07:40:38` Black-Litterman growth + index hedge             +9.4%   10.0   0.72  -21.8%  -21.8%   +9.9%  +8.9%   1.04
- `07:40:38`    2008 by class: {"costs": -0.0036, "stocks": -0.191, "bonds": 0.1154, "real": -0.0195, "cash": 0.0001, "hedge": 0.0409, "credit": -0.0002, "compounding": -0.0098}; worst falls: [{"peak": "2021-12", "bottom": "2022-12", "depth": -0.2184, "rec": "2024-09"}, {"peak": "2007-10", "bottom": "2008-10", "depth": -0.212, "rec": "2010-04"}]
- `07:40:38` Hierarchical risk parity                         +5.8%    6.4   0.55  -17.4%  -14.7%   +7.2%  +4.5%   0.33
- `07:40:38`    2008 by class: {"costs": -0.001, "stocks": -0.0701, "bonds": 0.0768, "credit": -0.0086, "real": 0.0007, "cash": 0.0, "compounding": -0.0088}; worst falls: [{"peak": "2021-12", "bottom": "2022-09", "depth": -0.1737, "rec": "2025-02"}, {"peak": "2008-03", "bottom": "2008-10", "depth": -0.1373, "rec": "2009-09"}]
- `07:40:38` Inverse volatility                               +6.8%    7.4   0.61  -19.3%  -15.7%   +7.7%  +6.0%   0.19
- `07:40:38`    2008 by class: {"costs": -0.0005, "stocks": -0.1557, "bonds": 0.0642, "credit": 0.0026, "real": 0.0047, "cash": 0.0, "compounding": -0.0067}; worst falls: [{"peak": "2008-05", "bottom": "2009-02", "depth": -0.1927, "rec": "2009-09"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.1917, "rec": "2024-07"}]
- `07:40:38` Equal weight                                     +9.7%   10.8   0.70  -31.2%  -18.9%   +7.7% +11.6%   0.24
- `07:40:38`    2008 by class: {"costs": -0.0005, "stocks": -0.2455, "bonds": 0.0441, "credit": 0.0037, "real": 0.0081, "cash": 0.0, "compounding": 0.0016}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.3122, "rec": "2010-04"}, {"peak": "2021-10", "bottom": "2022-09", "depth": -0.2241, "rec": "2024-03"}]
- `07:40:38` Market weights (no views)                        +7.4%   10.1   0.53  -41.7%  -30.9%   +6.5%  +8.2%   0.19
- `07:40:38`    2008 by class: {"costs": -0.0006, "stocks": -0.3748, "bonds": 0.0246, "real": 0.0068, "cash": 0.0002, "credit": 0.0013, "compounding": 0.0336}; worst falls: [{"peak": "2007-10", "bottom": "2009-02", "depth": -0.4175, "rec": "2013-10"}, {"peak": "2021-12", "bottom": "2022-09", "depth": -0.2184, "rec": "2024-06"}]
## 4. rebalancing (balanced portfolio)

- `07:40:38` Every month                CAGR +8.6% worst -25.0% turnover 0.80 costs 0.17% trades/yr 12.0
- `07:40:38` Every quarter              CAGR +8.4% worst -24.6% turnover 0.61 costs 0.13% trades/yr 4.01
- `07:40:38` Once a year                CAGR +8.9% worst -30.2% turnover 0.32 costs 0.07% trades/yr 1.0
- `07:40:38` Drift band 5 pts or 25%    CAGR +8.5% worst -25.8% turnover 0.76 costs 0.16% trades/yr 8.57
- `07:40:38` Drift band 10 pts or 35%   CAGR +8.6% worst -25.3% turnover 0.73 costs 0.15% trades/yr 7.6
## 5. views and today

- `07:40:38` view model: {"fit": {"b": [0.085981, 0.010269, 0.046603], "t": [4.8052, 0.5757, 2.327], "n": 4264}, "record": {"views": 3894, "months": 371, "hit_rate": 0.5403, "ic": 0.0897, "ic_t": 3.322, "top_minus_bottom_yearly": 0.1193}}
- `07:40:38` funds today: ['SPY', 'QQQ', 'IWM', 'EFA', 'EEM', 'VNQ', 'IEF', 'TLT', 'TIP', 'LQD', 'HYG', 'GLD', 'DBC', 'BTCUSD']; shrink 0.1766; S&P 500 below trend False; picker null
- `07:40:38` views: [{"s": "SPY", "q": 0.0757, "mom": 0.6032, "trend": 1.0, "omega": 0.001024}, {"s": "QQQ", "q": 0.1032, "mom": 0.682, "trend": 1.0, "omega": 0.001887}, {"s": "IWM", "q": 0.1011, "mom": 0.4933, "trend": 1.0, "omega": 0.00187}, {"s": "EFA", "q": 0.0763, "mom": 0.6435, "trend": 1.0, "omega": 0.001033}, {"s": "EEM", "q": 0.0339, "mom": 1.0539, "trend": -1.0, "omega": 0.001417}, {"s": "VNQ", "q": 0.0891, "mom": 0.0458, "trend": 1.0, "omega": 0.001566}, {"s": "IEF", "q": 0.0085, "mom": -0.9753, "trend": -1.0, "omega": 0.000257}, {"s": "TLT", "q": 0.0166, "mom": -0.8913, "trend": -1.0, "omega": 0.000941}, {"s": "TIP", "q": 0.0069, "mom": -0.9232, "trend": -1.0, "omega": 0.000162}, {"s": "LQD", "q": 0.0116, "mom": -0.7467, "trend": -1.0, "omega": 0.00041}, {"s": "HYG", "q": 0.0104, "mom": -0.313, "trend": -1.0, "omega": 0.000253}, {"s": "GLD", "q": 0.0257, "mom": 0.0023, "trend": -1.0, "omega": 0.001333}, {"s": "DBC", "q": 0.096, "mom": 2.4028, "trend": 1.0, "omega": 0.001297}, {"s": "BTCUSD", "q": 0.2395, "mom": -0.4918, "trend": 1.0, "omega": 0.012375}]
- `07:40:38` ✅ bl_cautious inside caps
- `07:40:38` bl_cautious: exp +6.9% vol +6.0% sharpe 0.4747 beta 0.3226 cash 0.3 w {"SPY": 0.0685, "QQQ": 0.0216, "IWM": 0.0231, "EEM": 0.0389, "IEF": 0.1066, "TIP": 0.1313, "HYG": 0.1318, "GLD": 0.0072, "DBC": 0.15, "BTCUSD": 0.0211} mix {"stocks": 0.1521, "bonds": 0.2378, "credit": 0.1318, "real": 0.1572, "crypto": 0.0211, "cash": 0.3}
- `07:40:38` ✅ bl_balanced inside caps
- `07:40:38` bl_balanced: exp +9.1% vol +10.0% sharpe 0.5052 beta 0.5861 cash 0.2603 w {"SPY": 0.1482, "QQQ": 0.034, "IWM": 0.0859, "EFA": 0.0886, "EEM": 0.1292, "VNQ": 0.011, "HYG": 0.0427, "DBC": 0.15, "BTCUSD": 0.05} mix {"stocks": 0.497, "bonds": 0.0, "credit": 0.0427, "real": 0.15, "crypto": 0.05, "cash": 0.2603}
- `07:40:38` ✅ bl_growth inside caps
- `07:40:38` bl_growth: exp +10.9% vol +14.0% sharpe 0.488 beta 0.8429 cash 0.0168 w {"SPY": 0.1266, "QQQ": 0.091, "IWM": 0.1474, "EFA": 0.1613, "EEM": 0.2, "VNQ": 0.0569, "DBC": 0.15, "BTCUSD": 0.05} mix {"stocks": 0.7832, "bonds": 0.0, "credit": 0.0, "real": 0.15, "crypto": 0.05, "cash": 0.0168}
- `07:40:38` ✅ hrp inside caps
- `07:40:38` hrp: exp +6.8% vol +7.8% sharpe 0.3537 beta 0.407 cash 0.0 w {"SPY": 0.0263, "QQQ": 0.0143, "IWM": 0.0159, "EFA": 0.0291, "EEM": 0.0349, "VNQ": 0.0316, "IEF": 0.1719, "TLT": 0.0316, "TIP": 0.2741, "LQD": 0.1085, "HYG": 0.1189, "GLD": 0.0627, "DBC": 0.0734, "BTCUSD": 0.0068} mix {"stocks": 0.1521, "bonds": 0.4776, "credit": 0.2274, "real": 0.1362, "crypto": 0.0068, "cash": 0.0}
- `07:40:38` ✅ invvol inside caps
- `07:40:38` invvol: exp +7.8% vol +9.6% sharpe 0.3952 beta 0.5512 cash 0.0 w {"SPY": 0.0612, "QQQ": 0.0451, "IWM": 0.0453, "EFA": 0.061, "EEM": 0.0521, "VNQ": 0.0495, "IEF": 0.1222, "TLT": 0.0639, "TIP": 0.1538, "LQD": 0.0968, "HYG": 0.1233, "GLD": 0.0537, "DBC": 0.0544, "BTCUSD": 0.0176} mix {"stocks": 0.3143, "bonds": 0.3399, "credit": 0.2201, "real": 0.1081, "crypto": 0.0176, "cash": 0.0}
- `07:40:38` ✅ equal inside caps
- `07:40:38` equal: exp +9.1% vol +11.5% sharpe 0.4405 beta 0.6756 cash 0.0 w {"SPY": 0.0731, "QQQ": 0.0731, "IWM": 0.0731, "EFA": 0.0731, "EEM": 0.0731, "VNQ": 0.0731, "IEF": 0.0731, "TLT": 0.0731, "TIP": 0.0731, "LQD": 0.0731, "HYG": 0.0731, "GLD": 0.0731, "DBC": 0.0731, "BTCUSD": 0.05} mix {"stocks": 0.4385, "bonds": 0.2192, "credit": 0.1462, "real": 0.1462, "crypto": 0.05, "cash": 0.0}
- `07:40:38` ✅ equilibrium inside caps
- `07:40:38` equilibrium: exp +8.1% vol +10.0% sharpe 0.4062 beta 0.6144 cash 0.1554 w {"SPY": 0.2666, "QQQ": 0.0056, "IWM": 0.029, "EFA": 0.1415, "EEM": 0.0546, "VNQ": 0.0216, "IEF": 0.0715, "TLT": 0.0769, "TIP": 0.026, "LQD": 0.0746, "HYG": 0.0291, "GLD": 0.0294, "DBC": 0.009, "BTCUSD": 0.0092} mix {"stocks": 0.5189, "bonds": 0.1744, "credit": 0.1036, "real": 0.0385, "crypto": 0.0092, "cash": 0.1554}
- `07:40:38` hedge: {"bl_growth": [{"target_beta": 0.5, "share": 0.1861, "dollars": 18607}, {"target_beta": 0.3, "share": 0.2946, "dollars": 29459}, {"target_beta": 0.0, "share": 0.4574, "dollars": 45738}], "bl_balanced": [{"target_beta": 0.5, "share": 0.0543, "dollars": 5428}, {"target_beta": 0.3, "share": 0.1804, "dollars": 18038}, {"target_beta": 0.0, "share": 0.3695, "dollars": 36952}]}
- `07:40:38` 0 problem(s)

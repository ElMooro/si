- `15:00:01` deployed 2026-12-19T14:58:40.000+0000
- `15:00:01` ✅ 1.0.1 is deployed
**Status:** success  
**Duration:** 72.2s  
**Finished:** 2026-12-19T15:01:13+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `15:01:13` log: inputs: 49 daily series, 16 currencies, 25 rate tables, FRED {'DTB3': 9246, 'DGS5': 9246, 'DGS10': 9246, 'DGS30': 9246}
- `15:01:13` log: assets: 52 on the board, verdict edge; trend replica risk
- `15:01:13` log: earnings bank: full read: 1012 of 1629 symbols, 1012 symbols
- `15:01:13` log: stocks: 501 scored (blend verdict none); earnings drift none on 83102 reports
- `15:01:13` log: alerts: 0 flips, e-mail not sent
- `15:01:13` log: REPORT RequestId: 12f8210e-c9ec-4bdd-a177-e1b82c222a5e	Duration: 51486.46 ms	Billed Duration: 51725 ms	Memory Size: 2048 MB	Max Memory Used: 516 MB	Init Duration: 238.26 ms	
XRAY TraceId: 1-6b269bf1-7aac740119b1f2fd00a3e80d	SegmentId: 1d602aeacabf9e36	Sampled: true
- `15:01:13` ✅ 1.0.1 wrote data/combined-score.json
- `15:01:13` earnings: {"verdict": "none", "train": {"top": {"cagr": 0.1837, "vol": 0.2, "sharpe": 0.794, "mdd": -0.5223, "months": 180}, "bottom": {"cagr": 0.2376, "vol": 0.2427, "sharpe": 0.873, "mdd": -0.5352, "months": 180}, "all": {"cagr": 0.1914, "vol": 0.1949, "sharpe": 0.842, "mdd": -0.4933, "months": 180}, "fifths_yearly": [0.2434, 0.185, 0.1689, 0.1943, 0.19], "top_minus_bottom_yearly": -0.0534, "top_minus_bottom_t": -1.42, "top_minus_all_yearly": -0.0054, "top_minus_all_t": -0.33, "months": 180}, "test": {"top": {"cagr": 0.154, "vol": 0.1721, "sharpe": 0.829, "mdd": -0.28, "months": 191}, "bottom": {"cagr": 0.1312, "vol": 0.1907, "sharpe": 0.659, "mdd": -0.2901, "months": 191}, "all": {"cagr": 0.1606, "vol": 0.1713, "sharpe": 0.865, "mdd": -0.2662, "months": 191}, "fifths_yearly": [0.1419, 0.1432, 0.196, 0.1783, 0.1589], "top_minus_bottom_yearly": 0.017, "top_minus_bottom_t": 0.76, "top_minus_all_yearly": -0.0055, "top_minus_all_t": -0.37, "months": 191}, "pct_surprise": {"train": {"top": {"cagr": 0.2003, "vol": 0.228, "sharpe": 0.784, "mdd": -0.5652, "months": 180}, "bottom": {"cagr": 0.2345, "vol": 0.2541, "sharpe": 0.834, "mdd": -0.6183, "months": 180}, "all": {"cagr": 0.1861, "vol": 0.1948, "sharpe": 0.819, "mdd": -0.4958, "months": 180}, "fifths_yearly": [0.2435, 0.1765, 0.1283, 0.2044, 0.2099], "top_minus_bottom_yearly": -0.0336, "top_minus_bottom_t": -0.83, "top_minus_all_yearly": 0.019, "top_minus_all_t": 0.89, "months": 180}, "test": {"top": {"cagr": 0.1881, "vol": 0.2577, "sharpe": 0.723, "mdd": -0.2925, "months": 191}, "bottom": {"cagr": 0.1238, "vol": 0.1953, "sharpe": 0.614, "mdd": -0.3006, "months": 191}, "all": {"cagr": 0.1597, "vol": 0.1713, "sharpe": 0.86, "mdd": -0.266, "months": 191}, "fifths_yearly": [0.1361, 0.1428, 0.1539, 0.179, 0.2025], "top_minus_bottom_yearly": 0.0663, "top_minus_bottom_t": 1.45, "top_minus_all_yearly": 0.0389, "top_minus_all_t": 1.1, "months": 191}, "verdict": "none"}, "reports": 83102, "companies": 915}
- `15:01:13` trend: positions 2026-11, {"from": "1997-01", "train": {"cagr": 0.1363, "vol": 0.1181, "sharpe": 0.892, "mdd": -0.0831, "months": 168}, "test": {"cagr": 0.0001, "vol": 0.1127, "sharpe": -0.084, "mdd": -0.3417, "months": 191}, "all": {"cagr": 0.0617, "vol": 0.1166, "sharpe": 0.381, "mdd": -0.3417, "months": 359}, "corr_spx": -0.204, "spx_worst_tenth": {"book": 0.0274, "spx": -0.0793}, "crises": [{"n": "Dot-com bust", "from": "2000-04", "to": "2002-09", "book": 0.3279, "spx": -0.4387}, {"n": "Financial crisis", "from": "2007-11", "to": "2009-02", "book": 0.3856, "spx": -0.5078}, {"n": "Euro crisis", "from": "2011-05", "to": "2011-09", "book": 0.0149, "spx": -0.1622}, {"n": "Covid crash", "from": "2020-02", "to": "2020-03", "book": 0.1808, "spx": -0.1941}, {"n": "2022 bear market", "from": "2022-01", "to": "2022-10", "book": 0.0698, "spx": -0.1774}]}
- `15:01:13` curve 371 months ['1996-01', 1.0169, 1.0407] .. ['2026-11', 35.5038, 11.2887]
- `15:01:13` signals: [["score_spx", "hold"], ["vrp", false], ["blead", "ON"], ["liq", true], ["cusum", -1], ["credit", false], ["vts", false], ["regime", "stressed"], ["trend_spx", false]]; flips today []; sent null
- `15:01:13` state: {"engine": "justhodl-combined-score", "version": "1.0.1", "at": "2026-12-19T15:00:53+00:00", "as_of": "2026-12-19", "elapsed_seconds": 51.3, "assets": 52, "stocks": 501, "earnings": "full read: 1012 of 1629 symbols", "flips": 0, "sent": false, "notes": {}}
- `15:01:13` ✅ earnings drift on 915 companies (past members included)
- `15:01:13` ✅ growth curve since 1996
- `15:01:13` ✅ replica positions for the month ahead
- `15:01:13` ✅ justhodl-combined-score 1.0.1 published

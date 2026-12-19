## 1. deploy and schedule

**Status:** success  
**Duration:** 74.9s  
**Finished:** 2026-12-19T03:10:37+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `03:09:24` deployed 2026-12-19T03:02:59.000+0000, 1536 MB, 600 s
- `03:09:24` ✅ the engine is deployed
- `03:09:24` ✅ async retries 0
- `03:09:24` ✅ schedule cron(15 23 * * ? *) ENABLED
- `03:09:27` ✅ bucket schedule manifest: added justhodl-quant-tools-daily (backup backups/quant-tools-20261219T030923Z/ in the private bucket)
## 2. first run

- `03:10:37` log: [WARNING]	2026-12-19T03:09:30.362Z	23aad000-0d12-4d8f-ada1-cfc94bd8ec81	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `03:10:37` log: [WARNING]	2026-12-19T03:09:30.381Z	23aad000-0d12-4d8f-ada1-cfc94bd8ec81	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `03:10:37` log: inputs: 46 price series, 14 currencies, 25 rate tables, FRED {'DTB3': 9246, 'DGS3MO': 9246, 'DGS5': 9246, 'DGS10': 9246, 'DGS30': 9246}
- `03:10:37` log: wrote {'doc': 10226, 'hist': 30097, 'regime': 31668, 'carry': 25432} in 53.4 s
- `03:10:37` log: REPORT RequestId: 23aad000-0d12-4d8f-ada1-cfc94bd8ec81	Duration: 53478.42 ms	Billed Duration: 53621 ms	Memory Size: 1536 MB	Max Memory Used: 287 MB	Init Duration: 141.93 ms	
XRAY TraceId: 1-6b25f567-04d9de67688a445b1d3a6750	SegmentId: e940f6a51e97fc3c	Sampled: true
- `03:10:37` ✅ the engine wrote data/quant-tools.json
- `03:10:37` as of 2026-12-18, 53.1 s, board 43 of 43, notes {}, input notes {}
- `03:10:37` tsmom markets 32: ['CLUSD', 'FX:AUD', 'FX:CAD', 'FX:CHF', 'FX:EUR', 'FX:GBP', 'FX:JPY', 'FX:NOK', 'FX:NZD', 'FX:SEK', 'GCUSD', 'HGUSD', 'NGUSD', 'PLUSD', 'SIUSD', 'UST10Y', 'UST30Y', 'UST5Y', '^AXJO', '^BVSP', '^FCHI', '^FTSE', '^GDAXI', '^GSPC', '^GSPTSE', '^HSI', '^KS11', '^MXX', '^N225', '^NDX', '^RUT', '^SSMI']
- `03:10:37` first row: {"px": 727.39, "d": "2026-12-18", "first": "1993-01-29", "momentum": {"m12_1": 0.1178, "live": 0.0993, "m12": 0.084, "signal": 1, "month": "2026-11"}, "garch": {"vol_1d": 0.2665, "vol_21d": 0.2563, "long_run": 0.1922, "pct": 90.1, "alpha": 0.1192, "beta": 0.8633, "half_life": 39.2}, "voltarget": {"size": 0.575, "normal_vol": 0.1475, "cap": 2.0}, "kalman": {"up": false, "days": 31, "slope_yr": -0.429, "line": 710.445629}, "hurst": {"h": 0.433, "pct": 47.0, "read": "mean-reverting"}, "cvar": {"var_1d": 0.0279, "cvar_1d": 0.042, "cvar_21d": 0.1416, "hist_cvar_1d": 0.0256}, "carry": null, "id": "SPY", "n": "S&P 500", "cls": "equity"}
- `03:10:37` regime now: {"state": "stressed", "p": [0.004, 0.815, 0.18], "exposure": 0.46, "d": "2026-12-18", "days": 15}; model {"mu_yr": [24.2, -0.6, -48.1], "vol_yr": [8.8, 18.2, 44.4], "stay_days": [44.0, 30.0, 25.0], "A": [[0.9773, 0.0227, 0.0], [0.0262, 0.9671, 0.0067], [0.0, 0.0401, 0.9599]], "fit_through": "2025-12-31"}
- `03:10:37` regime rule record (live): {"train": {"hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}, "rule": {"cagr": 3.5, "sharpe": 0.38, "mdd": -35.8}}, "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 7.1, "sharpe": 0.74, "mdd": -13.7}}}
- `03:10:37` momentum portfolio record (live): {"train": {"long_short": {"cagr": 4.83, "vol": 4.36, "sharpe": 1.11, "mdd": -9.2}, "long_flat": {"cagr": 4.55, "vol": 3.88, "sharpe": 1.17, "mdd": -6.2}, "hold": {"cagr": 4.18, "vol": 5.22, "sharpe": 0.81, "mdd": -13.8}}, "test": {"long_short": {"cagr": 0.76, "vol": 4.13, "sharpe": 0.2, "mdd": -10.3}, "long_flat": {"cagr": 0.88, "vol": 3.9, "sharpe": 0.24, "mdd": -9.1}, "hold": {"cagr": 0.89, "vol": 5.92, "sharpe": 0.18, "mdd": -13.1}}}; positions [{"id": "^GSPC", "signal": 1, "m12_1": 0.0729, "vol": 0.2206, "size": 0.453}, {"id": "CLUSD", "signal": 1, "m12_1": 0.435, "vol": 0.4378, "size": 0.228}, {"id": "^KS11", "signal": 1, "m12_1": 0.239, "vol": 0.5121, "size": 0.195}, {"id": "^N225", "signal": 1, "m12_1": 0.1933, "vol": 0.3193, "size": 0.313}, {"id": "^SSMI", "signal": 1, "m12_1": 0.1202, "vol": 0.1191, "size": 0.84}, {"id": "^MXX", "signal": 1, "m12_1": 0.1188, "vol": 0.1552, "size": 0.644}, {"id": "^RUT", "signal": 1, "m12_1": 0.1085, "vol": 0.2189, "size": 0.457}, {"id": "^BVSP", "signal": 1, "m12_1": 0.1069, "vol": 0.3923, "size": 0.255}]
- `03:10:37` carry basket record (live): {"train": {"cagr": 7.51, "vol": 10.08, "sharpe": 0.77, "mdd": -17.4}, "test": {"cagr": 3.68, "vol": 7.84, "sharpe": 0.5, "mdd": -17.5}}; now [{"cur": "BRL", "rate": 13.75, "rate_month": "2026-11", "usd": 4.19, "gap": 9.56, "side": "long"}, {"cur": "ZAR", "rate": 7.19, "rate_month": "2026-11", "usd": 4.19, "gap": 3.0, "side": "long"}, {"cur": "MXN", "rate": 6.63, "rate_month": "2026-11", "usd": 4.19, "gap": 2.44, "side": "long"}, {"cur": "INR", "rate": 5.75, "rate_month": "2026-11", "usd": 4.19, "gap": 1.56, "side": "long"}, {"cur": "AUD", "rate": 4.93, "rate_month": "2026-11", "usd": 4.19, "gap": 0.74, "side": ""}, {"cur": "NOK", "rate": 4.67, "rate_month": "2026-11", "usd": 4.19, "gap": 0.48, "side": ""}, {"cur": "GBP", "rate": 3.95, "rate_month": "2026-11", "usd": 4.19, "gap": -0.24, "side": ""}, {"cur": "KRW", "rate": 3.37, "rate_month": "2026-11", "usd": 4.19, "gap": -0.82, "side": ""}, {"cur": "NZD", "rate": 3.19, "rate_month": "2026-11", "usd": 4.19, "gap": -1.0, "side": ""}, {"cur": "CAD", "rate": 2.63, "rate_month": "2026-11", "usd": 4.19, "gap": -1.56, "side": ""}, {"cur": "SEK", "rate": 2.15, "rate_month": "2026-11", "usd": 4.19, "gap": -2.04, "side": "short"}, {"cur": "EUR", "rate": 2.03, "rate_month": "2026-01", "usd": 4.19, "gap": -2.16, "side": "short"}, {"cur": "JPY", "rate": 1.85, "rate_month": "2026-11", "usd": 4.19, "gap": -2.34, "side": "short"}, {"cur": "CHF", "rate": -0.04, "rate_month": "2026-11", "usd": 4.19, "gap": -4.24, "side": "short"}]; bonds {"d": "2026-12-17", "spread": 0.7, "y10": 4.99, "bill": 4.29}
- `03:10:37` regime table first rows: [{"id": "SPY", "n": "S&P 500", "calm": {"ret": 5.7, "vol": 11.2, "ratio": 0.51, "days": 3463}, "stressed": {"ret": 16.1, "vol": 19.3, "ratio": 0.84, "days": 3746}, "crisis": {"ret": 16.8, "vol": 42.4, "ratio": 0.4, "days": 584}}, {"id": "QQQ", "n": "Nasdaq 100", "calm": {"ret": 5.6, "vol": 15.8, "ratio": 0.35, "days": 3166}, "stressed": {"ret": 18.1, "vol": 30.3, "ratio": 0.6, "days": 3275}, "crisis": {"ret": 32.4, "vol": 48.3, "ratio": 0.67, "days": 547}}, {"id": "IWM", "n": "Russell 2000 small caps", "calm": {"ret": 2.5, "vol": 16.3, "ratio": 0.16, "days": 3141}, "stressed": {"ret": 21.8, "vol": 23.7, "ratio": 0.92, "days": 3007}, "crisis": {"ret": -2.5, "vol": 48.7, "ratio": -0.05, "days": 532}}, {"id": "EFA", "n": "Developed markets outside the US", "calm": {"ret": 2.4, "vol": 13.1, "ratio": 0.19, "days": 3106}, "stressed": {"ret": 17.4, "vol": 19.9, "ratio": 0.87, "days": 2772}, "crisis": {"ret": -7.6, "vol": 47.3, "ratio": -0.16, "days": 493}}]
- `03:10:37` history: spx weeks 1616 from 1996-01-05; regime weeks 1616; momentum months 372; carry months 371
- `03:10:37` regime file days 7793 from 1996-01-02 to 2026-12-18; carry file gaps ['AUD', 'BRL', 'CAD', 'CHF', 'EUR', 'GBP', 'INR', 'JPY', 'KRW', 'MXN', 'NOK', 'NZD', 'SEK', 'ZAR'], term months 372
- `03:10:37` ✅ S&P 500 first on the board
- `03:10:37` ✅ at least 38 of 43 markets on the board (43)
- `03:10:37` ✅ regime file runs 1996 to this week
- `03:10:37` ✅ momentum portfolio has 28+ markets
- `03:10:37` ✅ justhodl-quant-tools first run published

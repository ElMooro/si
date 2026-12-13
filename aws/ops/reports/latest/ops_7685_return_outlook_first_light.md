# ops 7685 - return outlook: deployed, first reading

**Status:** failure  
**Duration:** 17.3s  
**Finished:** 2026-12-13T06:39:57+00:00  

## Error

```
SystemExit: 1
```

## Log
## A. what is deployed

- `06:39:41` justhodl-return-outlook: code of 2026-12-13T05:31:46; 1024 MB, 600 s
- `06:39:41` ✅ deployed code is the repository's
- `06:39:41` ✅ schedule justhodl-return-outlook-daily: cron(40 21 * * ? *) ENABLED
## B. a run by hand

- `06:39:56` run in 15 s
- `06:39:56`   log: START RequestId: 54a80919-421f-425d-9c4e-db8215860a9e Version: $LATEST
- `06:39:56`   log: [fetch] 9 FRED series, S&P 500 504 months (1985-01 to 2026-12); missing ['spx deep history (Yahoo): only 504 months']
- `06:39:56`   log: [done] 1 month +0.8%, 6 months +3.1%, 1 year +5.1%; 13.6
- `06:39:56`   log: END RequestId: 54a80919-421f-425d-9c4e-db8215860a9e
- `06:39:56`   log: REPORT RequestId: 54a80919-421f-425d-9c4e-db8215860a9e	Duration: 14360.76 ms	Billed Duration: 14515 ms	Memory Size: 1024 MB	Max Memory Used: 120 MB	Init Duration: 153.79 ms	
- `06:39:56`   log: XRAY TraceId: 1-6b1e3dad-23c96b3930f523a617c8ee1f	SegmentId: 7601b0fc0f4a1384	Sampled: true	
- `06:39:56` answer: {"ok": true, "as_of": "2026-12", "headline": "1 month +0.8%, 6 months +3.1%, 1 year +5.1%", "missing": ["spx deep history (Yahoo): only 504 months"], "took": 13.6}
## C. the reading

- `06:39:57` ✅ data/return-outlook.json is public (77789 bytes)
- `06:39:57` ✅ history.json is public
- `06:39:57` ✅ _state.json holds only run time and headline (same rule as the other engines' state files)
- `06:39:57` head: {"as_of": "2026-12", "spx": 7066.17, "spx_month": "2026-12", "headline": "1 month +0.8%, 6 months +3.1%, 1 year +5.1%", "verdict_12m": "Worse than usual", "prob_up_12m": 69.0}
- `06:39:57` missing: ['spx deep history (Yahoo): only 504 months']
- `06:39:57` ✅ three horizons: ['12m', '1m', '6m']
- `06:39:57`   1m: expected 0.84 (usual 0.81) up 64.0% (usual 64.0%) range -4.96..5.81 middle 1.27 | look-alikes 1.99 up 77.0% | About usual | record weak | months 384
- `06:39:57`   6m: expected 3.07 (usual 5.0) up 67.0% (usual 74.0%) range -8.39..13.0 middle 3.98 | look-alikes 8.1 up 73.0% | About usual | record weak | months 379
- `06:39:57`   12m: expected 5.07 (usual 10.16) up 69.0% (usual 79.0%) range -12.92..21.7 middle 6.43 | look-alikes 10.46 up 73.0% | Worse than usual | record not reliable | months 373
- `06:39:57`   Trend vs 10-month average        now -4.04 z -0.98 third low push12 0.57 push6 0.4 | that third next 12m 6.6 up 66.7%
- `06:39:57`   Last 12 months                   now 3.22 z -0.42 third low push12 -1.2 push6 -0.71 | that third next 12m 7.9 up 74.2%
- `06:39:57`   Below its 12-month high          now 8.07 z 0.35 third high push12 0.49 push6 0.42 | that third next 12m 7.1 up 65.6%
- `06:39:57`   How jumpy (12-month)             now 14.26 z 0.06 third middle push12 0.15 push6 0.1 | that third next 12m 8.7 up 72.6%
- `06:39:57`   Riskier bond spread              now 1.54 z -1.11 third low push12 1.49 push6 1.04 | that third next 12m 15.4 up 86.3%
- `06:39:57`   Spread change, 6 months          now 0.01 z 0.01 third middle push12 0.01 push6 0.0 | that third next 12m 11.3 up 82.4%
- `06:39:57`   10-year minus 3-month yield      now 0.85 z -0.44 third middle push12 0.62 push6 0.46 | that third next 12m 9.9 up 76.7%
- `06:39:57`   Fed funds change, 12 months      now 0.16 z 0.1 third middle push12 0.33 push6 0.22 | that third next 12m 10.3 up 78.7%
- `06:39:57`   Stocks vs economy, vs 20 years   now 62.23 z 1.38 third high push12 -6.72 push6 -3.41 | that third next 12m 8.0 up 64.7%
- `06:39:57`   Unemployment off its low         now 0.0 z -0.4 third low push12 -0.84 push6 -0.45 | that third next 12m 10.1 up 83.9%
- `06:39:57`   test 1m 1975 to 1995: null
- `06:39:57`   test 1m 1996 to 2009: {"months": 61, "rank_corr": 0.1, "top_third_mean": 0.73, "bottom_third_mean": -1.58, "spread": 2.31, "side_right_pct": 54.1, "actual_mean": -0.09, "up_pct": 59.02}
- `06:39:57`   test 1m 2010 to 2026: {"months": 203, "rank_corr": 0.03, "top_third_mean": 1.17, "bottom_third_mean": 1.13, "spread": 0.04, "side_right_pct": 52.22, "actual_mean": 1.02, "up_pct": 64.53}
- `06:39:57`   test 1m all: {"months": 264, "rank_corr": 0.04, "top_third_mean": 0.93, "bottom_third_mean": 0.61, "spread": 0.32, "side_right_pct": 52.65, "actual_mean": 0.76, "up_pct": 63.26}
- `06:39:57`   test 6m 1975 to 1995: null
- `06:39:57`   test 6m 1996 to 2009: {"months": 56, "rank_corr": 0.11, "top_third_mean": 4.78, "bottom_third_mean": -3.71, "spread": 8.49, "side_right_pct": 53.57, "actual_mean": 0.41, "up_pct": 62.5}
- `06:39:57`   test 6m 2010 to 2026: {"months": 198, "rank_corr": 0.03, "top_third_mean": 7.72, "bottom_third_mean": 5.99, "spread": 1.74, "side_right_pct": 50.51, "actual_mean": 6.29, "up_pct": 78.79}
- `06:39:57`   test 6m all: {"months": 254, "rank_corr": 0.05, "top_third_mean": 6.74, "bottom_third_mean": 3.65, "spread": 3.09, "side_right_pct": 51.18, "actual_mean": 4.99, "up_pct": 75.2}
- `06:39:57`   test 12m 1975 to 1995: null
- `06:39:57`   test 12m 1996 to 2009: {"months": 50, "rank_corr": -0.05, "top_third_mean": 5.27, "bottom_third_mean": 9.84, "spread": -4.56, "side_right_pct": 46.0, "actual_mean": -0.23, "up_pct": 58.0}
- `06:39:57`   test 12m 2010 to 2026: {"months": 192, "rank_corr": -0.03, "top_third_mean": 13.6, "bottom_third_mean": 14.29, "spread": -0.7, "side_right_pct": 58.85, "actual_mean": 12.97, "up_pct": 85.94}
- `06:39:57`   test 12m all: {"months": 242, "rank_corr": -0.07, "top_third_mean": 11.66, "bottom_third_mean": 11.11, "spread": 0.55, "side_right_pct": 56.2, "actual_mean": 10.24, "up_pct": 80.17}
- `06:39:57`   look-alike {"month": "2022-02", "spx": 4373.94, "next_1m": 3.58, "next_6m": -9.58, "next_12m": -9.23, "trend": -1.8, "credit": 2.04, "curve": 1.6}
- `06:39:57`   look-alike {"month": "2000-02", "spx": 1366.42, "next_1m": 9.67, "next_6m": 11.07, "next_12m": -9.26, "trend": 0.6, "credit": 1.77, "curve": 0.97}
- `06:39:57`   look-alike {"month": "2025-03", "spx": 5611.85, "next_1m": -0.76, "next_6m": 19.18, "next_12m": 16.33, "trend": -2.6, "credit": 1.65, "curve": 0.08}
- `06:39:57`   look-alike {"month": "1998-08", "spx": 957.28, "next_1m": 6.24, "next_6m": 29.36, "next_12m": 37.93, "trend": -8.6, "credit": 1.8, "curve": 0.44}
- `06:39:57`   look-alike {"month": "2022-05", "spx": 4132.15, "next_1m": -8.39, "next_6m": -1.26, "next_12m": 1.15, "trend": -7.0, "credit": 2.22, "curve": 1.92}
- `06:39:57`   look-alike {"month": "2018-10", "spx": 2711.74, "next_1m": 1.79, "next_6m": 8.63, "next_12m": 12.02, "trend": -1.7, "credit": 1.92, "curve": 0.9}
- `06:39:57`   look-alike {"month": "1999-09", "spx": 1282.71, "next_1m": 6.25, "next_6m": 16.83, "next_12m": 11.99, "trend": -1.1, "credit": 2.28, "curve": 1.24}
- `06:39:57`   look-alike {"month": "1997-03", "spx": 757.12, "next_1m": 5.84, "next_6m": 25.12, "next_12m": 45.52, "trend": 5.3, "credit": 1.49, "curve": 1.55}
- `06:39:57`   look-alike {"month": "1996-07", "spx": 639.95, "next_1m": 1.88, "next_6m": 22.85, "next_12m": 49.12, "trend": 0.6, "credit": 1.48, "curve": 1.72}
- `06:39:57`   look-alike {"month": "2007-07", "spx": 1455.27, "next_1m": 1.29, "next_6m": -5.27, "next_12m": -12.91, "trend": 0.8, "credit": 1.65, "curve": 0.18}
- `06:39:57`   look-alike {"month": "2021-09", "spx": 4307.54, "next_1m": 6.91, "next_6m": 5.17, "next_12m": -16.76, "trend": 4.6, "credit": 1.86, "curve": 1.33}
- `06:39:57`   look-alike {"month": "2020-02", "spx": 2954.22, "next_1m": -12.51, "next_6m": 18.49, "next_12m": 29.01, "trend": -2.1, "credit": 2.11, "curve": -0.02}
- `06:39:57`   look-alike {"month": "2018-04", "spx": 2648.05, "next_1m": 2.16, "next_6m": 2.41, "next_12m": 11.25, "trend": 1.1, "credit": 1.8, "curve": 1.11}
- `06:39:57`   look-alike {"month": "2019-02", "spx": 2784.49, "next_1m": 1.79, "next_6m": 5.1, "next_12m": 6.1, "trend": 1.2, "credit": 2.27, "curve": 0.29}
- `06:39:57`   look-alike {"month": "1998-01", "spx": 980.28, "next_1m": 7.04, "next_6m": 14.32, "next_12m": 30.54, "trend": 7.1, "credit": 1.65, "curve": 0.5}
- `06:39:57` extras {'vix': {'month': '2026-12', 'value': 21.18, 'source': 'FRED VIXCLS, Cboe VIX'}, 'hy': {'month': '2026-12', 'value': 3.58, 'source': 'FRED BAMLH0A0HYM2, ICE BofA high-yield spread'}}; took 13.6
- `06:39:57` ✅ as of 2026-12
- `06:39:57` ✗ history: 265 calls from 2004-12, S&P 500 from 1985-01

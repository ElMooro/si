# ops 7685 - return outlook: deployed, first reading

**Status:** success  
**Duration:** 54.1s  
**Finished:** 2026-12-13T07:28:14+00:00  

## Log
## A. what is deployed

- `07:27:21` justhodl-return-outlook: code of 2026-12-13T06:50:05; 1024 MB, 600 s
- `07:27:21` ✅ deployed code is the repository's
- `07:27:21` ✅ schedule justhodl-return-outlook-daily: cron(40 21 * * ? *) ENABLED
## B. a run by hand

- `07:28:13` run in 52 s
- `07:28:13`   log: START RequestId: 42dc1480-f0a5-424b-8958-7542f191b8d5 Version: $LATEST
- `07:28:13`   log: [spx] Shiller monthly averages added: 1368 months, now from 1871-01
- `07:28:13`   log: [fetch] 9 FRED series, S&P 500 1872 months (1871-01 to 2026-12); missing []
- `07:28:13`   log: [done] 1 month +0.4%, 6 months +3.0%, 1 year +6.5%; 50.8
- `07:28:13`   log: END RequestId: 42dc1480-f0a5-424b-8958-7542f191b8d5
- `07:28:13`   log: REPORT RequestId: 42dc1480-f0a5-424b-8958-7542f191b8d5	Duration: 51547.65 ms	Billed Duration: 51703 ms	Memory Size: 1024 MB	Max Memory Used: 120 MB	Init Duration: 154.37 ms	
- `07:28:13`   log: XRAY TraceId: 1-6b1e48d9-77ae8a7d67bdd55b76638b1e	SegmentId: 3812c43b3b6e015c	Sampled: true	
- `07:28:13` answer: {"ok": true, "as_of": "2026-12", "headline": "1 month +0.4%, 6 months +3.0%, 1 year +6.5%", "missing": [], "took": 50.8}
## C. the reading

- `07:28:13` ✅ data/return-outlook.json is public (88417 bytes)
- `07:28:14` ✅ history.json is public
- `07:28:14` ✅ _state.json holds only run time and headline (same rule as the other engines' state files)
- `07:28:14` head: {"as_of": "2026-12", "spx": 7066.17, "spx_month": "2026-12", "headline": "1 month +0.4%, 6 months +3.0%, 1 year +6.5%", "verdict_12m": "About usual", "prob_up_12m": 71.0}
- `07:28:14` missing: []
- `07:28:14` ✅ three horizons: ['12m', '1m', '6m']
- `07:28:14`   1m: expected 0.42 (usual 0.69) up 59.0% (usual 61.0%) range -4.46..4.92 middle 0.8 | look-alikes 1.64 up 70.0% | About usual | record not reliable | months 797
- `07:28:14`   6m: expected 2.98 (usual 4.35) up 65.0% (usual 69.0%) range -9.67..14.72 middle 4.16 | look-alikes 7.08 up 67.0% | About usual | record not reliable | months 792
- `07:28:14`   12m: expected 6.55 (usual 8.79) up 71.0% (usual 75.0%) range -13.5..24.07 middle 7.83 | look-alikes 9.11 up 73.0% | About usual | record not reliable | months 786
- `07:28:14`   Trend vs 10-month average        now -4.04 z -0.94 third low push12 -0.22 push6 -0.09 | that third next 12m 8.3 up 70.7%
- `07:28:14`   Last 12 months                   now 3.22 z -0.34 third low push12 -0.08 push6 -0.19 | that third next 12m 10.2 up 77.4%
- `07:28:14`   Below its 12-month high          now 8.07 z 0.37 third high push12 0.19 push6 0.09 | that third next 12m 9.7 up 73.9%
- `07:28:14`   How jumpy (12-month)             now 14.26 z 0.23 third middle push12 0.48 push6 0.29 | that third next 12m 9.1 up 73.2%
- `07:28:14`   Riskier bond spread              now 1.54 z -0.62 third low push12 0.32 push6 0.05 | that third next 12m 8.3 up 74.2%
- `07:28:14`   Spread change, 6 months          now 0.01 z 0.01 third middle push12 0.01 push6 0.01 | that third next 12m 8.5 up 75.8%
- `07:28:14`   10-year minus 3-month yield      now 0.85 z -0.44 third middle push12 -0.32 push6 0.0 | that third next 12m 11.2 up 80.1%
- `07:28:14`   Fed funds change, 12 months      now 0.16 z 0.07 third middle push12 -0.03 push6 -0.03 | that third next 12m 9.4 up 75.7%
- `07:28:14`   Stocks vs economy, vs 20 years   now 62.23 z 1.34 third high push12 -1.99 push6 -1.09 | that third next 12m 6.7 up 68.9%
- `07:28:14`   Unemployment off its low         now 0.0 z -0.5 third low push12 -0.6 push6 -0.42 | that third next 12m 7.2 up 73.1%
- `07:28:14`   test 1m 1975 to 1995: {"months": 252, "rank_corr": 0.16, "top_third_mean": 1.74, "bottom_third_mean": 0.43, "spread": 1.31, "side_right_pct": 52.78, "actual_mean": 0.94, "up_pct": 62.3}
- `07:28:14`   test 1m 1996 to 2009: {"months": 168, "rank_corr": -0.13, "top_third_mean": -0.27, "bottom_third_mean": 1.08, "spread": -1.35, "side_right_pct": 44.05, "actual_mean": 0.42, "up_pct": 60.71}
- `07:28:14`   test 1m 2010 to 2026: {"months": 203, "rank_corr": -0.03, "top_third_mean": 1.4, "bottom_third_mean": 1.8, "spread": -0.4, "side_right_pct": 53.2, "actual_mean": 1.02, "up_pct": 64.53}
- `07:28:14`   test 1m all: {"months": 623, "rank_corr": 0.03, "top_third_mean": 0.98, "bottom_third_mean": 1.1, "spread": -0.12, "side_right_pct": 50.56, "actual_mean": 0.82, "up_pct": 62.6}
- `07:28:14`   test 6m 1975 to 1995: {"months": 252, "rank_corr": 0.25, "top_third_mean": 10.47, "bottom_third_mean": 4.11, "spread": 6.36, "side_right_pct": 57.54, "actual_mean": 5.43, "up_pct": 69.84}
- `07:28:14`   test 6m 1996 to 2009: {"months": 168, "rank_corr": -0.41, "top_third_mean": -3.05, "bottom_third_mean": 8.51, "spread": -11.56, "side_right_pct": 28.57, "actual_mean": 2.8, "up_pct": 65.48}
- `07:28:14`   test 6m 2010 to 2026: {"months": 198, "rank_corr": 0.02, "top_third_mean": 7.52, "bottom_third_mean": 6.58, "spread": 0.94, "side_right_pct": 42.93, "actual_mean": 6.29, "up_pct": 78.79}
- `07:28:14`   test 6m all: {"months": 618, "rank_corr": -0.01, "top_third_mean": 4.84, "bottom_third_mean": 5.66, "spread": -0.82, "side_right_pct": 44.98, "actual_mean": 4.99, "up_pct": 71.52}
- `07:28:14`   test 12m 1975 to 1995: {"months": 252, "rank_corr": 0.29, "top_third_mean": 17.59, "bottom_third_mean": 9.13, "spread": 8.46, "side_right_pct": 56.75, "actual_mean": 11.09, "up_pct": 78.17}
- `07:28:14`   test 12m 1996 to 2009: {"months": 168, "rank_corr": -0.4, "top_third_mean": -4.96, "bottom_third_mean": 15.65, "spread": -20.61, "side_right_pct": 35.71, "actual_mean": 5.83, "up_pct": 68.45}
- `07:28:14`   test 12m 2010 to 2026: {"months": 192, "rank_corr": -0.18, "top_third_mean": 12.95, "bottom_third_mean": 16.71, "spread": -3.77, "side_right_pct": 34.9, "actual_mean": 12.97, "up_pct": 85.94}
- `07:28:14`   test 12m all: {"months": 612, "rank_corr": -0.02, "top_third_mean": 9.08, "bottom_third_mean": 11.39, "spread": -2.31, "side_right_pct": 44.12, "actual_mean": 10.24, "up_pct": 77.94}
- `07:28:14`   look-alike {"month": "2025-03", "spx": 5611.85, "next_1m": -0.76, "next_6m": 19.18, "next_12m": 16.33, "trend": -2.6, "credit": 1.65, "curve": 0.08}
- `07:28:14`   look-alike {"month": "2022-02", "spx": 4373.94, "next_1m": 3.58, "next_6m": -9.58, "next_12m": -9.23, "trend": -1.8, "credit": 2.04, "curve": 1.6}
- `07:28:14`   look-alike {"month": "2018-10", "spx": 2711.74, "next_1m": 1.79, "next_6m": 8.63, "next_12m": 12.02, "trend": -1.7, "credit": 1.92, "curve": 0.9}
- `07:28:14`   look-alike {"month": "1962-05", "spx": 64.07, "next_1m": -11.68, "next_6m": -4.68, "next_12m": 11.35, "trend": -8.2, "credit": 1.13, "curve": 1.18}
- `07:28:14`   look-alike {"month": "2000-02", "spx": 1366.42, "next_1m": 9.67, "next_6m": 11.07, "next_12m": -9.26, "trend": 0.6, "credit": 1.77, "curve": 0.97}
- `07:28:14`   look-alike {"month": "2020-02", "spx": 2954.22, "next_1m": -12.51, "next_6m": 18.49, "next_12m": 29.01, "trend": -2.1, "credit": 2.11, "curve": -0.02}
- `07:28:14`   look-alike {"month": "1968-03", "spx": 90.62, "next_1m": 7.39, "next_6m": 13.71, "next_12m": 11.46, "trend": -4.5, "credit": 1.11, "curve": 0.57}
- `07:28:14`   look-alike {"month": "1966-05", "spx": 88.27, "next_1m": -0.83, "next_6m": -6.67, "next_12m": 6.7, "trend": -4.0, "credit": 0.7, "curve": 0.14}
- `07:28:14`   look-alike {"month": "1990-01", "spx": 329.08, "next_1m": 0.85, "next_6m": 8.23, "next_12m": 4.51, "trend": -2.2, "credit": 1.73, "curve": 0.57}
- `07:28:14`   look-alike {"month": "1969-03", "spx": 101.01, "next_1m": 2.01, "next_6m": -4.82, "next_12m": -10.73, "trend": -2.5, "credit": 1.21, "curve": 0.28}
- `07:28:14`   look-alike {"month": "1990-04", "spx": 330.8, "next_1m": 9.2, "next_6m": -8.1, "next_12m": 13.46, "trend": -3.2, "credit": 1.51, "curve": 1.02}
- `07:28:14`   look-alike {"month": "1997-03", "spx": 757.12, "next_1m": 5.84, "next_6m": 25.12, "next_12m": 45.52, "trend": 5.3, "credit": 1.49, "curve": 1.55}
- `07:28:14`   look-alike {"month": "2018-04", "spx": 2648.05, "next_1m": 2.16, "next_6m": 2.41, "next_12m": 11.25, "trend": 1.1, "credit": 1.8, "curve": 1.11}
- `07:28:14`   look-alike {"month": "2022-05", "spx": 4132.15, "next_1m": -8.39, "next_6m": -1.26, "next_12m": 1.15, "trend": -7.0, "credit": 2.22, "curve": 1.92}
- `07:28:14`   look-alike {"month": "2007-07", "spx": 1455.27, "next_1m": 1.29, "next_6m": -5.27, "next_12m": -12.91, "trend": 0.8, "credit": 1.65, "curve": 0.18}
- `07:28:14` extras {'vix': {'month': '2026-12', 'value': 21.18, 'source': 'FRED VIXCLS, Cboe VIX'}, 'hy': {'month': '2026-12', 'value': 3.58, 'source': 'FRED BAMLH0A0HYM2, ICE BofA high-yield spread'}}; took 50.8
- `07:28:14` ✅ as of 2026-12
- `07:28:14` ✅ history: 624 calls from 1975-01, S&P 500 from 1950-01

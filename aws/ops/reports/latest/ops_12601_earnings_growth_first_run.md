## 1. deploy and schedule

**Status:** success  
**Duration:** 58.9s  
**Finished:** 2026-12-19T16:27:30+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `16:26:31` deployed 2026-12-19T16:20:41.000+0000, 2048 MB, 600 s
- `16:26:31` ✅ the engine is deployed
- `16:26:32` ✅ async retries 0
- `16:26:32` ✅ schedule cron(12 0 * * ? *) ENABLED
- `16:26:32` ✅ bucket schedule manifest already lists justhodl-earnings-growth-daily
## 2. dry run

- `16:26:51` dry: {"dry": true, "counts": {"growing": 390, "flat": 50, "falling": 57, "n": 497, "no_read": 6, "mc_share": {"growing": 88.0, "flat": 5.8, "falling": 6.2}, "turned_up": 64, "turned_down": 32}, "spx": {"t": "S&P 500", "name": "S&P 500 index (aggregate)", "sector": "All", "g": 25.6, "month": "2026-09", "cls": "growing", "ttm": 295.52, "med_g": 14.3, "net": 67.0}, "notes": [], "record": [["breadth_level", 30, "none"], ["breadth_turn", 6, "none"], ["eps_accel", 12, "none"], ["eps_growth", 0, "none"], ["beat_trend", 12, "risk"], ["revision_proxy", null, "none"], ["dxy", 0, "risk"], ["erp", -2, "none"]], "dxy_lead": {"h6": {"train": {"n": 180, "corr": -0.14, "base_slower": 59, "thr": 10, "n_strong": 24, "hit_slower": 79}, "test": {"n": 183, "corr": -0.37, "base_slower": 54, "thr": 10, "n_strong": 22, "hit_slower": 86}, "verdict": "no lead"}, "h12": {"train": {"n": 180, "corr": 0.18, "base_slower": 56, "thr": 10, "n_strong": 24, "hit_slower": 67}, "test": {"n": 177, "corr": -0.22, "base_slower": 49, "thr": 10, "n_strong": 22, "hit_slower": 64}, "verdict": "no lead"}}}
- `16:26:51` ✅ dry run built the desk
## 3. real run

- `16:27:30` log: inputs: 854 companies, 503 members, 1534 changes, shiller 1872, fred {'DEXUSEU': 7007, 'DEXJPUS': 14022, 'DEXUSUK': 14028, 'DEXCAUS': 14034, 'DEXSDUS': 14027, 'DEXSZUS': 14028, 'DEXGEUS': 0, 'EXGEUS': 372, 'DGS10': 14231, 'TB3MS': 683, 'CP': 227, 'GDP': 227}, spx 9310
- `16:27:30` log: REPORT RequestId: 0bcf5c8b-f42c-44b2-9b64-0f308ee304fc	Duration: 17826.62 ms	Billed Duration: 17995 ms	Memory Size: 2048 MB	Max Memory Used: 269 MB	Init Duration: 168.36 ms	
XRAY TraceId: 1-6b26b038-6069fef7222d50e833f75370	SegmentId: 5dc4546932f9b3f1	Sampled: true
- `16:27:30` log: inputs: 854 companies, 503 members, 1534 changes, shiller 1872, fred {'DEXUSEU': 7007, 'DEXJPUS': 14022, 'DEXUSUK': 14028, 'DEXCAUS': 14034, 'DEXSDUS': 14027, 'DEXSZUS': 14028, 'DEXGEUS': 0, 'EXGEUS': 372, 'DGS10': 14231, 'TB3MS': 683, 'CP': 227, 'GDP': 227}, spx 9310
- `16:27:30` log: published: {"growing": 390, "flat": 50, "falling": 57, "n": 497, "no_read": 6, "mc_share": {"growing": 88.0, "flat": 5.8, "falling": 6.2}, "turned_up": 64, "turned_down": 32}, 16.9 s
- `16:27:30` log: REPORT RequestId: 4a46dd18-c92a-4bc6-946c-0c82cf26c416	Duration: 17464.03 ms	Billed Duration: 17465 ms	Memory Size: 2048 MB	Max Memory Used: 276 MB	
XRAY TraceId: 1-6b26b04b-04e7f4414ecebad555e03481	SegmentId: d3c5b0fbf7a497a8	Sampled: true
- `16:27:30` ✅ the engine wrote data/earnings-growth.json
- `16:27:30` as of 2026-12-19, 16.9 s, notes [], coverage {"companies_with_history": 824, "months": 372, "cov_1996": 44, "cov_now": 99}
- `16:27:30` S&P 500: {"t": "S&P 500", "name": "S&P 500 index (aggregate)", "sector": "All", "g": 25.6, "month": "2026-09", "cls": "growing", "ttm": 295.52, "med_g": 14.3, "net": 67.0}
- `16:27:30` counts: {"growing": 390, "flat": 50, "falling": 57, "n": 497, "no_read": 6, "mc_share": {"growing": 88.0, "flat": 5.8, "falling": 6.2}, "turned_up": 64, "turned_down": 32}
- `16:27:30` sector {"sector": "Energy", "n": 22, "growing": 20, "flat": 1, "falling": 1, "net": 86.4, "med_g": 37.5, "w_g": 55.3, "med_acc": 1.6, "med_rev_g": 15.7, "beat": 100, "net_ago": -17.4}
- `16:27:30` sector {"sector": "Communication Services", "n": 21, "growing": 17, "flat": 1, "falling": 3, "net": 66.7, "med_g": 33.7, "w_g": 61.5, "med_acc": 1.7, "med_rev_g": 9.0, "beat": 86, "net_ago": 63.6}
- `16:27:30` sector {"sector": "Information Technology", "n": 85, "growing": 76, "flat": 3, "falling": 6, "net": 82.4, "med_g": 27.4, "w_g": 49.0, "med_acc": 1.8, "med_rev_g": 17.6, "beat": 94, "net_ago": 65.0}
- `16:27:30` sector {"sector": "Real Estate", "n": 30, "growing": 20, "flat": 2, "falling": 8, "net": 40.0, "med_g": 25.6, "w_g": 30.5, "med_acc": -5.7, "med_rev_g": 5.2, "beat": 50, "net_ago": 19.4}
- `16:27:30` sector {"sector": "Financials", "n": 70, "growing": 61, "flat": 4, "falling": 5, "net": 80.0, "med_g": 17.1, "w_g": 20.5, "med_acc": -8.0, "med_rev_g": 6.1, "beat": 86, "net_ago": 82.6}
- `16:27:30` sector {"sector": "Industrials", "n": 76, "growing": 64, "flat": 5, "falling": 7, "net": 75.0, "med_g": 13.1, "w_g": 21.1, "med_acc": 2.7, "med_rev_g": 8.3, "beat": 84, "net_ago": 43.2}
- `16:27:30` sector {"sector": "Materials", "n": 19, "growing": 12, "flat": 3, "falling": 4, "net": 42.1, "med_g": 10.7, "w_g": 28.7, "med_acc": -5.3, "med_rev_g": 7.9, "beat": 53, "net_ago": 19.0}
- `16:27:30` sector {"sector": "Health Care", "n": 59, "growing": 43, "flat": 8, "falling": 8, "net": 59.3, "med_g": 10.3, "w_g": 10.0, "med_acc": -1.2, "med_rev_g": 7.8, "beat": 95, "net_ago": 46.7}
- `16:27:30` sector {"sector": "Utilities", "n": 31, "growing": 23, "flat": 8, "falling": 0, "net": 74.2, "med_g": 9.2, "w_g": 25.5, "med_acc": 5.2, "med_rev_g": 7.9, "beat": 90, "net_ago": 53.1}
- `16:27:30` sector {"sector": "Consumer Discretionary", "n": 54, "growing": 34, "flat": 9, "falling": 11, "net": 42.6, "med_g": 8.9, "w_g": 33.7, "med_acc": -0.6, "med_rev_g": 7.2, "beat": 67, "net_ago": 28.8}
- `16:27:30` sector {"sector": "Consumer Staples", "n": 30, "growing": 20, "flat": 6, "falling": 4, "net": 53.3, "med_g": 8.8, "w_g": 11.0, "med_acc": -1.3, "med_rev_g": 5.5, "beat": 90, "net_ago": -22.9}
- `16:27:30` gauge {"id": "net", "label": "Net earnings breadth", "unit": "pts", "month": "2026-12", "value": 67.0, "year_ago": 42.7, "change": 24.3, "note": "Growing minus falling, share of S&P 500 members"}
- `16:27:30` gauge {"id": "grow", "label": "Companies growing", "unit": "%", "month": "2026-12", "value": 78.5, "year_ago": 62.1, "change": 16.4, "note": "Share of members with earnings up more than 5% on a year"}
- `16:27:30` gauge {"id": "eps_yoy", "label": "S&P 500 earnings growth", "unit": "%", "month": "2026-09", "value": 25.6, "year_ago": 17.5, "change": 8.1, "note": "Index 12-month reported earnings per share on a year (S&P via Shiller)"}
- `16:27:30` gauge {"id": "eps_acc", "label": "Earnings acceleration", "unit": "pts", "month": "2026-09", "value": 7.6, "year_ago": 4.4, "change": 3.2, "note": "Change in S&P 500 earnings growth over 3 months"}
- `16:27:30` gauge {"id": "med_g", "label": "Median company growth", "unit": "%", "month": "2026-12", "value": 14.3, "year_ago": 9.0, "change": 5.3, "note": "Median member's trailing-four-quarter EPS growth"}
- `16:27:30` gauge {"id": "med_acc", "label": "Median quarterly acceleration", "unit": "pts", "month": "2026-12", "value": -0.8, "year_ago": 1.2, "change": -2.0, "note": "Median member's latest-quarter growth minus the quarter before"}
- `16:27:30` gauge {"id": "beat", "label": "Beat rate", "unit": "%", "month": "2026-12", "value": 83.7, "year_ago": 83.3, "change": 0.4, "note": "Members beating the EPS estimate in the last 3 months"}
- `16:27:30` gauge {"id": "sur", "label": "Average surprise", "unit": "%", "month": "2026-12", "value": 7.2, "year_ago": 7.7, "change": -0.5, "note": "Average EPS surprise in the last 3 months"}
- `16:27:30` gauge {"id": "rev_grow", "label": "Revenue growth breadth", "unit": "%", "month": "2026-12", "value": 69.6, "year_ago": 55.5, "change": 14.1, "note": "Members with revenue up more than 5% on a year"}
- `16:27:30` gauge {"id": "margin", "label": "Profit margin (US companies)", "unit": "% of GDP", "month": "2026-09", "value": 13.37, "year_ago": 11.51, "change": 1.9, "note": "Corporate profits after tax over GDP (BEA)"}
- `16:27:30` gauge {"id": "ey", "label": "S&P 500 earnings yield", "unit": "%", "month": "2026-12", "value": 4.05, "year_ago": 3.44, "change": 0.6, "note": "12-month earnings over price"}
- `16:27:30` gauge {"id": "erp", "label": "Earnings yield minus 10-year", "unit": "pts", "month": "2026-12", "value": -0.92, "year_ago": -0.71, "change": -0.2, "note": "The Fed model gap"}
- `16:27:30` gauge {"id": "dxy", "label": "Dollar index (DXY)", "unit": "", "month": "2026-12", "value": 105.44, "year_ago": 98.36, "change": 7.1, "note": "ICE weights on Federal Reserve exchange rates"}
- `16:27:30` gauge {"id": "dxy_yoy", "label": "Dollar index change on a year", "unit": "%", "month": "2026-12", "value": 7.2, "year_ago": -9.4, "change": 16.6, "note": "A rising dollar trims S&P 500 earnings earned abroad"}
- `16:27:30` buy and hold: {"train": {"cagr": 6.7, "sharpe": 0.29, "worst": -50.9, "months": 180, "in_market": 100}, "test": {"cagr": 13.6, "sharpe": 0.87, "worst": -23.9, "months": 190, "in_market": 100}}
- `16:27:30` test breadth_level   p 30 none train {"cagr": 7.2, "sharpe": 0.36, "worst": -43.2, "months": 180, "in_market": 76} test {"cagr": 7.7, "sharpe": 0.54, "worst": -24.6, "months": 190, "in_market": 72} spread {"on": 3.3, "off": 3.3, "n_on": 137, "n_off": 43, "up_on": 68, "up_off": 60} / {"on": 4.2, "off": 11.0, "n_on": 132, "n_off": 53, "up_on": 72, "up_off": 98} now True
- `16:27:30` test breadth_turn    p 6 none train {"cagr": 8.9, "sharpe": 0.6, "worst": -17.8, "months": 174, "in_market": 45} test {"cagr": 7.5, "sharpe": 0.71, "worst": -13.5, "months": 190, "in_market": 52} spread {"on": 5.7, "off": 1.1, "n_on": 78, "n_off": 96, "up_on": 73, "up_off": 58} / {"on": 4.2, "off": 8.1, "n_on": 94, "n_off": 91, "up_on": 73, "up_off": 86} now True
- `16:27:30` test eps_accel       p 12 none train {"cagr": 9.4, "sharpe": 0.66, "worst": -13.1, "months": 180, "in_market": 44} test {"cagr": 6.6, "sharpe": 0.59, "worst": -20.0, "months": 190, "in_market": 47} spread {"on": 6.5, "off": 0.7, "n_on": 79, "n_off": 101, "up_on": 77, "up_off": 57} / {"on": 4.8, "off": 7.3, "n_on": 86, "n_off": 99, "up_on": 80, "up_off": 79} now True
- `16:27:30` test eps_growth      p 0 none train {"cagr": 10.0, "sharpe": 0.65, "worst": -23.0, "months": 180, "in_market": 66} test {"cagr": 7.8, "sharpe": 0.54, "worst": -23.9, "months": 190, "in_market": 72} spread {"on": 5.4, "off": -0.9, "n_on": 119, "n_off": 61, "up_on": 73, "up_off": 52} / {"on": 4.6, "off": 9.9, "n_on": 132, "n_off": 53, "up_on": 75, "up_off": 91} now True
- `16:27:30` test beat_trend      p 12 risk train {"cagr": 7.2, "sharpe": 0.4, "worst": -28.3, "months": 174, "in_market": 55} test {"cagr": 9.8, "sharpe": 0.9, "worst": -15.0, "months": 190, "in_market": 55} spread {"on": 5.5, "off": 0.3, "n_on": 95, "n_off": 79, "up_on": 73, "up_off": 56} / {"on": 6.3, "off": 5.9, "n_on": 100, "n_off": 85, "up_on": 80, "up_off": 79} now True
- `16:27:30` test revision_proxy  p None none train null test null spread null / null now None
- `16:27:30` test dxy             p 0 risk train {"cagr": 5.4, "sharpe": 0.27, "worst": -24.4, "months": 180, "in_market": 49} test {"cagr": 8.6, "sharpe": 0.86, "worst": -16.3, "months": 190, "in_market": 42} spread {"on": 1.1, "off": 5.4, "n_on": 89, "n_off": 91, "up_on": 64, "up_off": 68} / {"on": 7.7, "off": 5.0, "n_on": 79, "n_off": 106, "up_on": 86, "up_off": 75} now False
- `16:27:30` test erp             p -2 none train {"cagr": 7.1, "sharpe": 0.33, "worst": -50.9, "months": 180, "in_market": 78} test {"cagr": 13.6, "sharpe": 0.87, "worst": -23.9, "months": 190, "in_market": 100} spread {"on": 4.5, "off": -1.0, "n_on": 140, "n_off": 40, "up_on": 71, "up_off": 48} / null now True
- `16:27:30` dxy lead: {"h6": {"train": {"n": 180, "corr": -0.14, "base_slower": 59, "thr": 10, "n_strong": 24, "hit_slower": 79}, "test": {"n": 183, "corr": -0.37, "base_slower": 54, "thr": 10, "n_strong": 22, "hit_slower": 86}, "verdict": "no lead"}, "h12": {"train": {"n": 180, "corr": 0.18, "base_slower": 56, "thr": 10, "n_strong": 24, "hit_slower": 67}, "test": {"n": 177, "corr": -0.22, "base_slower": 49, "thr": 10, "n_strong": 22, "hit_slower": 64}, "verdict": "no lead"}}
- `16:27:30` top companies: [["SNDK", 999.0, "growing"], ["MU", 881.0, "growing"], ["ALB", 748.1, "growing"], ["PSX", 587.0, "growing"], ["MPC", 571.7, "growing"], ["GEV", 520.7, "growing"], ["VLO", 495.4, "growing"], ["UDR", 373.8, "growing"], ["BXP", 363.8, "growing"], ["DOW", 351.1, "growing"], ["EG", 299.8, "growing"], ["LITE", 298.7, "growing"], ["BE", 267.6, "growing"], ["INTC", 253.8, "growing"], ["SKYD", 238.4, "growing"]]
- `16:27:30` bottom companies: [["MRK", -63.9, "falling", null], ["UBER", -67.2, "falling", null], ["CHTR", -73.2, "falling", null], ["VMRK", -90.2, "falling", null], ["MOS", -91.6, "falling", null], ["GILD", -103.8, "falling", null], ["LYV", -112.3, "falling", null], ["COIN", -113.8, "falling", null], ["ARE", -241.2, "falling", null], ["BRK-B", null, null, "no report history"], ["HONA", null, null, "no report history"], ["VYLR", null, null, "no report history"], ["Q", null, null, "no report history"], ["FDXF", null, null, "no report history"], ["BF-B", null, null, "no report history"]]
- `16:27:30` hist 1996-01 {"grow": 70.6, "flat": 14.5, "fall": 15.0, "net": 55.6, "cov": 44, "med_g": 13.8, "beat": 45.8, "sur": 3.8, "rev_grow": 74.0, "eps_yoy": 8.8, "eps_acc": -13.6, "ey": 5.47, "erp": -0.19, "dxy": 85.76, "dxy_yoy": -1.8, "margin": 6.83}
- `16:27:30` hist 1998-08 {"grow": 72.8, "flat": 11.2, "fall": 16.0, "net": 56.8, "cov": 51, "med_g": 13.1, "beat": 65.7, "sur": 4.2, "rev_grow": 66.2, "eps_yoy": -5.5, "eps_acc": -2.3, "ey": 4.09, "erp": -1.25, "dxy": 101.14, "dxy_yoy": 1.2, "margin": 5.87}
- `16:27:30` hist 2000-12 {"grow": 72.7, "flat": 9.7, "fall": 17.6, "net": 55.0, "cov": 56, "med_g": 15.9, "beat": 49.2, "sur": 1.0, "rev_grow": 68.4, "eps_yoy": 3.8, "eps_acc": -18.4, "ey": 4.07, "erp": -1.17, "dxy": 109.56, "dxy_yoy": 7.6, "margin": 5.11}
- `16:27:30` hist 2001-12 {"grow": 45.6, "flat": 14.7, "fall": 39.6, "net": 6.0, "cov": 58, "med_g": 3.2, "beat": 53.1, "sur": 6.0, "rev_grow": 56.6, "eps_yoy": -50.6, "eps_acc": -3.3, "ey": 2.47, "erp": -2.62, "dxy": 116.7, "dxy_yoy": 6.5, "margin": 4.81}
- `16:27:30` hist 2002-12 {"grow": 52.9, "flat": 11.4, "fall": 35.7, "net": 17.2, "cov": 60, "med_g": 7.1, "beat": 51.0, "sur": 3.0, "rev_grow": 38.5, "eps_yoy": 11.7, "eps_acc": 5.6, "ey": 3.41, "erp": -0.62, "dxy": 101.98, "dxy_yoy": -12.6, "margin": 6.71}
- `16:27:30` hist 2008-09 {"grow": 61.9, "flat": 13.2, "fall": 24.9, "net": 37.0, "cov": 73, "med_g": 10.2, "beat": 60.9, "sur": 3.8, "rev_grow": 64.8, "eps_yoy": -41.5, "eps_acc": -2.0, "ey": 4.4, "erp": 0.72, "dxy": 79.36, "dxy_yoy": 1.8, "margin": 8.62}
- `16:27:30` hist 2008-12 {"grow": 57.8, "flat": 12.2, "fall": 30.0, "net": 27.8, "cov": 74, "med_g": 9.3, "beat": 59.6, "sur": 0.7, "rev_grow": 64.6, "eps_yoy": -77.5, "eps_acc": -36.0, "ey": 5.09, "erp": 2.67, "dxy": 81.44, "dxy_yoy": 6.3, "margin": 5.29}
- `16:27:30` hist 2009-06 {"grow": 36.8, "flat": 15.2, "fall": 48.0, "net": -11.2, "cov": 75, "med_g": -3.4, "beat": 62.7, "sur": 7.8, "rev_grow": 36.4, "eps_yoy": -85.4, "eps_acc": 3.2, "ey": 0.75, "erp": -2.98, "dxy": 80.23, "dxy_yoy": 10.7, "margin": 8.34}
- `16:27:30` hist 2009-12 {"grow": 25.4, "flat": 15.4, "fall": 59.2, "net": -33.8, "cov": 76, "med_g": -12.2, "beat": 77.9, "sur": 17.5, "rev_grow": 16.7, "eps_yoy": 242.5, "eps_acc": 315.2, "ey": 1.12, "erp": -2.47, "dxy": 77.86, "dxy_yoy": -4.4, "margin": 10.23}
- `16:27:30` hist 2015-12 {"grow": 54.5, "flat": 20.5, "fall": 25.0, "net": 29.5, "cov": 88, "med_g": 6.8, "beat": 67.4, "sur": 6.0, "rev_grow": 34.7, "eps_yoy": -15.4, "eps_acc": -1.0, "ey": 4.44, "erp": 2.19, "dxy": 98.68, "dxy_yoy": 9.3, "margin": 9.47}
- `16:27:30` hist 2016-06 {"grow": 48.4, "flat": 21.8, "fall": 29.8, "net": 18.5, "cov": 91, "med_g": 4.7, "beat": 68.7, "sur": 6.1, "rev_grow": 33.6, "eps_yoy": -8.4, "eps_acc": 4.5, "ey": 4.12, "erp": 2.47, "dxy": 96.35, "dxy_yoy": 1.0, "margin": 9.97}
- `16:27:30` hist 2020-06 {"grow": 44.9, "flat": 23.6, "fall": 31.5, "net": 13.4, "cov": 97, "med_g": 3.2, "beat": 65.5, "sur": 3.3, "rev_grow": 36.9, "eps_yoy": -26.6, "eps_acc": -13.2, "ey": 3.75, "erp": 3.02, "dxy": 97.39, "dxy_yoy": 1.3, "margin": 9.31}
- `16:27:30` hist 2021-06 {"grow": 55.0, "flat": 13.3, "fall": 31.7, "net": 23.3, "cov": 99, "med_g": 8.1, "beat": 85.5, "sur": 18.6, "rev_grow": 41.0, "eps_yoy": 60.0, "eps_acc": 49.8, "ey": 2.98, "erp": 1.46, "dxy": 92.42, "dxy_yoy": -5.1, "margin": 12.71}
- `16:27:30` hist 2022-09 {"grow": 66.1, "flat": 15.5, "fall": 18.5, "net": 47.6, "cov": 99, "med_g": 14.2, "beat": 74.5, "sur": 5.3, "rev_grow": 75.1, "eps_yoy": 6.7, "eps_acc": -14.4, "ey": 5.36, "erp": 1.84, "dxy": 112.27, "dxy_yoy": 19.1, "margin": 11.65}
- `16:27:30` hist 2023-06 {"grow": 48.0, "flat": 22.5, "fall": 29.5, "net": 18.5, "cov": 99, "med_g": 4.2, "beat": 78.4, "sur": 8.8, "rev_grow": 62.2, "eps_yoy": -5.9, "eps_acc": 5.6, "ey": 3.94, "erp": 0.19, "dxy": 102.86, "dxy_yoy": -1.8, "margin": 11.3}
- `16:27:30` hist 2024-12 {"grow": 60.1, "flat": 15.0, "fall": 24.8, "net": 35.3, "cov": 99, "med_g": 8.0, "beat": 75.3, "sur": 6.5, "rev_grow": 44.5, "eps_yoy": 9.2, "eps_acc": 0.5, "ey": 3.41, "erp": -0.99, "dxy": 108.51, "dxy_yoy": 7.3, "margin": 12.09}
- `16:27:30` hist 2026-11 {"grow": 78.1, "flat": 10.7, "fall": 11.3, "net": 66.8, "cov": 99, "med_g": 14.3, "beat": 84.0, "sur": 7.6, "rev_grow": 69.6, "eps_yoy": null, "eps_acc": null, "ey": 3.87, "erp": -1.09, "dxy": 104.56, "dxy_yoy": 5.1, "margin": null}
- `16:27:30` hist 2026-12 {"grow": 78.5, "flat": 10.1, "fall": 11.5, "net": 67.0, "cov": 99, "med_g": 14.3, "beat": 83.7, "sur": 7.2, "rev_grow": 69.6, "eps_yoy": null, "eps_acc": null, "ey": 4.05, "erp": -0.92, "dxy": 105.44, "dxy_yoy": 7.2, "margin": null}
- `16:27:30` ✅ dollar index 2000-12: built 109.56 vs ICE close about 109.1
- `16:27:30` ✅ dollar index 2008-03: built 71.71 vs ICE close about 71.8
- `16:27:30` ✅ dollar index 2011-04: built 73.03 vs ICE close about 73.1
- `16:27:30` ✅ dollar index 2015-03: built 98.37 vs ICE close about 98.4
- `16:27:30` ✅ dollar index 2016-12: built 102.14 vs ICE close about 102.2
- `16:27:30` ✅ dollar index 2020-12: built 89.88 vs ICE close about 89.9
- `16:27:30` ✅ dollar index 2022-09: built 112.27 vs ICE close about 112.1
- `16:27:30` ✅ 497 companies classified
- `16:27:30` ✅ breadth from 1996
- `16:27:30` ✅ 11 sectors
- `16:27:30` ✅ justhodl-earnings-growth first run published

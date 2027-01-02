## 1. deploy and schedule

**Status:** success  
**Duration:** 104.9s  
**Finished:** 2026-12-17T08:27:01+00:00  

## Log
- `08:25:17` deployed 2026-12-17T08:13:30.000+0000, 1536 MB, 900 s
- `08:25:17` ✅ the engine is deployed
- `08:25:17` ✅ schedule cron(55 22 * * ? *) ENABLED
- `08:25:18` ✅ bucket schedule manifest: added justhodl-risk-engine-daily (backup backups/risk-engine-20261217T082517Z/ in the private bucket)
## 2. runs

- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:41.013Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 9
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:41.016Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 7
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:41.670Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:41.691Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 7
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:43.146Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:43.294Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:43.309Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:44.008Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:44.013Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:44.014Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.091Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.093Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.096Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.100Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.101Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: [WARNING]	2026-12-17T08:26:45.107Z	0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `08:27:00` run 1 log: REPORT RequestId: 0cbb85aa-f68c-4b3d-9c7e-b3aa0ba7bd36	Duration: 86550.65 ms	Billed Duration: 86705 ms	Memory Size: 1536 MB	Max Memory Used: 1294 MB	Init Duration: 154.27 ms	
XRAY TraceId: 1-6b239c6e-7ec9fcca6836828610b6ad53	SegmentId: 7f4a8b002c771358	Sampled: true
- `08:27:00` run 1 state: {"engine": "justhodl-risk-engine", "version": "1.0.0", "at": "2026-12-17T08:26:38+00:00", "as_of": "2026-12-16", "read": 636, "behind": 0, "left_out": [], "elapsed_seconds": 85.8}
- `08:27:00` ✅ the engine wrote data/risk-engine.json
## 3. what it wrote

- `08:27:00` ✅ calendar 1995-12-29 to 2026-12-16, 7792 days
- `08:27:00` ✅ universe starts with the S&P 500 fund (636 symbols)
- `08:27:00` ✅ S&P 500 members on the shelf: 500
- `08:27:00` behind: []
- `08:27:00` left out: []
- `08:27:00` notes: {}
- `08:27:00` kinds: {'fund': 133, 'coin': 3, 'stock': 500}
- `08:27:00` with a stand-in before they traded: 225; without real or stand-in days from 1996: 105
- `08:27:00` SPY: i0 1 p0 None last 2026-12-16 px 696.15 vol 0.1546 beta 1.0 adv 43453524871 sec None fb {"spx": 1.0, "ndx": 0.6932, "rates": 0.02193, "credit": -0.0937, "dollar": -0.914, "oil": -0.0141, "gold": 0.179, "vix": -0.00463} proxy null
- `08:27:00` AAPL: i0 1 p0 None last 2026-12-16 px 326.57 vol 0.2521 beta 0.584 adv 14780599258 sec Information Technology fb {"spx": 0.9707, "ndx": 0.6684, "rates": 0.0314, "credit": -0.10349, "dollar": -0.2771, "oil": 0.0206, "gold": 0.0066, "vix": -0.00433} proxy null
- `08:27:00` NVDA: i0 774 p0 None last 2026-12-16 px 123.28 vol 0.5362 beta 2.457 adv 46415023951 sec Information Technology fb {"spx": 2.2955, "ndx": 1.7445, "rates": 0.06496, "credit": -0.17671, "dollar": -1.5913, "oil": 0.0673, "gold": 0.4041, "vix": -0.00947} proxy null
- `08:27:00` TSLA: i0 3650 p0 None last 2026-12-16 px 363.56 vol 0.4842 beta 2.032 adv 13674660950 sec Consumer Discretionary fb {"spx": 1.8989, "ndx": 1.5462, "rates": 0.02844, "credit": -0.1459, "dollar": -1.1521, "oil": -0.0112, "gold": 0.3569, "vix": -0.0082} proxy null
- `08:27:01` META: i0 4127 p0 None last 2026-12-16 px 677.91 vol 0.434 beta 1.341 adv 9694332990 sec Communication Services fb {"spx": 1.4697, "ndx": 1.127, "rates": 0.01013, "credit": -0.11144, "dollar": -1.1047, "oil": -0.0882, "gold": 0.3518, "vix": -0.00603} proxy null
- `08:27:01` TLT: i0 1657 p0 1 last 2026-12-16 px 81.64 vol 0.0998 beta 0.083 adv 3180664633 sec None fb {"spx": -0.0543, "ndx": -0.0511, "rates": -0.14013, "credit": 0.0255, "dollar": -0.3135, "oil": -0.077, "gold": 0.0442, "vix": 0.00068} proxy {"from": 1, "to": 1656, "market_beta": 0.002, "yield_beta": -0.1073, "r2": 0.892, "days": 756, "sec_etf": null}
- `08:27:01` GLD: i0 2239 p0 None last 2026-12-16 px 335.09 vol 0.3012 beta 0.78 adv 3636770507 sec None fb {"spx": 0.3043, "ndx": 0.2093, "rates": -0.02026, "credit": -0.01791, "dollar": -1.7573, "oil": -0.023, "gold": 1.0, "vix": -0.00121} proxy null
- `08:27:01` HYG: i0 2839 p0 1 last 2026-12-16 px 76.08 vol 0.0396 beta 0.18 adv 3074004560 sec None fb {"spx": 0.1728, "ndx": 0.1095, "rates": -0.01857, "credit": -0.02189, "dollar": -0.3046, "oil": -0.012, "gold": 0.0377, "vix": -0.0009} proxy {"from": 1, "to": 2838, "market_beta": 0.396, "yield_beta": -0.0018, "r2": 0.352, "days": 756, "sec_etf": null}
- `08:27:01` IBIT: i0 7057 p0 1 last 2026-12-16 px 24.76 vol 0.4652 beta 1.536 adv 2618039082 sec None fb {"spx": 0.879, "ndx": 0.6232, "rates": 0.0315, "credit": -0.09245, "dollar": -2.2525, "oil": 0.026, "gold": 0.3393, "vix": -0.00403} proxy {"from": 1, "to": 7056, "market_beta": 1.289, "yield_beta": 0.0216, "r2": 0.18, "days": 735, "sec_etf": null}
- `08:27:01` BTCUSD: i0 3466 p0 None last 2026-12-16 px 45109.19 vol 0.4685 beta 1.45 adv 1863409839775410 sec None fb {"spx": 0.7855, "ndx": 0.5526, "rates": 0.03915, "credit": -0.08055, "dollar": -2.1125, "oil": 0.0205, "gold": 0.2807, "vix": -0.00377} proxy null
- `08:27:01` XLC: i0 5657 p0 1 last 2026-12-16 px 108.8 vol 0.1827 beta 0.677 adv 716466429 sec None fb {"spx": 0.8615, "ndx": 0.5957, "rates": 0.01402, "credit": -0.08494, "dollar": -0.9629, "oil": -0.0411, "gold": 0.2244, "vix": -0.00395} proxy {"from": 1, "to": 5656, "market_beta": 0.99, "yield_beta": -0.0165, "r2": 0.8, "days": 756, "sec_etf": null}
- `08:27:01` S&P 500 sector weights: {"Information Technology": 0.3423, "Financials": 0.1258, "Consumer Discretionary": 0.1056, "Health Care": 0.1041, "Communication Services": 0.0992, "Industrials": 0.0751, "Consumer Staples": 0.0566, "Energy": 0.033, "Utilities": 0.024, "Real Estate": 0.0186, "Materials": 0.0158}
- `08:27:01` factor weeks: {"from": "2023-12-22", "to": "2026-12-16", "weeks": 156}
- `08:27:01` stale (no close in the last week): 0 []
## 4. sanity: S&P 500 fund through the crises and by year

- `08:27:01` ✅ return count matches the calendar (7792)
- `08:27:01` Asian crisis 1997-10-07..1997-10-27: S&P 500 fund -11.2%
- `08:27:01` Russia default and LTCM 1998-07-17..1998-10-08: S&P 500 fund -18.2%
- `08:27:01` Dot-com bust 2000-03-24..2002-10-09: S&P 500 fund -47.5%
- `08:27:01` September 11 attacks 2001-09-10..2001-09-21: S&P 500 fund -11.3%
- `08:27:01` 2008 financial crisis 2007-10-09..2009-03-09: S&P 500 fund -55.2%
- `08:27:01` Lehman collapse 2008-09-12..2008-11-20: S&P 500 fund -39.8%
- `08:27:01` Flash crash and euro debt 2010-04-23..2010-07-02: S&P 500 fund -15.7%
- `08:27:01` US downgrade and euro crisis 2011-07-22..2011-10-03: S&P 500 fund -17.9%
- `08:27:01` China devaluation 2015-08-17..2015-08-25: S&P 500 fund -11.1%
- `08:27:01` Oil crash 2015-11-03..2016-02-11: S&P 500 fund -12.8%
- `08:27:01` February 2018 volatility shock 2018-01-26..2018-02-08: S&P 500 fund -10.1%
- `08:27:01` Fed tightening, late 2018 2018-09-20..2018-12-24: S&P 500 fund -19.3%
- `08:27:01` 2020 Covid crash 2020-02-19..2020-03-23: S&P 500 fund -33.7%
- `08:27:01` 2022 inflation and rate shock 2022-01-03..2022-10-12: S&P 500 fund -24.5%
- `08:27:01` 2023 regional bank failures 2023-03-08..2023-03-17: S&P 500 fund -1.9%
- `08:27:01` 2024 yen carry unwind 2024-07-16..2024-08-05: S&P 500 fund -8.4%
- `08:27:01` 2025 tariff shock 2025-02-19..2025-04-08: S&P 500 fund -18.8%
- `08:27:01` years: 1996 +22.5%, 1997 +33.5%, 1998 +28.7%, 1999 +20.4%, 2000 -9.7%, 2001 -11.7%, 2002 -21.6%, 2003 +28.2%, 2004 +10.7%, 2005 +4.8%, 2006 +15.9%, 2007 +5.1%, 2008 -36.8%, 2009 +26.3%, 2010 +15.1%, 2011 +1.9%, 2012 +16.0%, 2013 +32.3%, 2014 +13.5%, 2015 +1.2%, 2016 +12.0%, 2017 +21.7%, 2018 -4.6%, 2019 +31.2%, 2020 +18.3%, 2021 +28.7%, 2022 -18.2%, 2023 +26.2%, 2024 +24.9%, 2025 +17.7%, 2026 +2.9%
- `08:27:01` ✅ 2008 total return -36.8% (SPY's was about -36.8%)
- `08:27:01` 0 problem(s)

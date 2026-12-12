# ops 7549 - earnings desk diagnosis (read only)

**Status:** success  
**Duration:** 6.8s  
**Finished:** 2026-12-12T03:57:46+00:00  

## Log
- `03:57:39` state Active, modified 2026-12-07T21:22:04.000+0000, env keys ['ANTHROPIC_KEY', 'FMP_KEY']
- `03:57:39` no EventBridge rule targets the function
- `03:57:40` no resource policy (An error occurred (ResourceNotFoundException) when calling the GetPolicy operati)
## last log lines

- `03:57:40` stream 2026/08/18/[$LATEST]cc4c24ce82ff47a696909c068c41d8ca last 2026-08-18 01:28
- `03:57:40` stream 2026/08/18/[$LATEST]a866d55f69e34813a8f5e4b392e1dec8 last 2026-08-18 01:17
## FMP endpoints with the function's key

- `03:57:41` calendar 7 days: 603 rows, with EPS actual 455, dates ['2026-12-01']..['2026-12-07'], sample {"symbol": "CKF.AX", "date": "2026-12-07", "epsActual": 0.2593, "epsEstimated": 0.2719, "revenueActual": 819615200, "revenueEstimated": 766958300, "lastUpdated": "2026-12-11"}
- `03:57:42` calendar 35 days: 4000 rows, with EPS actual 3241, dates ['2026-11-17']..['2026-12-11'], sample {"symbol": "0HFR.L", "date": "2026-12-11", "epsActual": null, "epsEstimated": -0.11, "revenueActual": null, "revenueEstimated": null, "lastUpdated": "2026-12-09"}
- `03:57:43` transcript latest: 100 rows, with EPS actual 0, dates ['2026-12-07']..['2026-12-11'], sample {"symbol": "JOUT", "period": "Q4", "fiscalYear": 2026, "date": "2026-12-11"}
- `03:57:45` transcript dates AAPL: 85 rows, with EPS actual 0, dates ['2005-10-13']..['2026-11-02'], sample {"quarter": 4, "fiscalYear": 2026, "date": "2026-11-02"}

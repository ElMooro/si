# ops 7300 - the repaired Taiwan export-orders engine, dry run from the checkout, 2026-12-07 08:24 UTC

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-12-07T08:24:34+00:00  

## Data

| failed |
|---|
| 0 |

## Log
## A. the engine's handler in dry mode

- `08:24:29` ✅ nothing was written
- `08:24:29` ✅ version 1.1.0; doors {"export_orders": "open-data platform copy", "semiconductor": "open-data platform copy", "order": ["ministry", "open-data platform copy"], "stale_after_months": 3}; stale True; errors None
- `08:24:29` export orders              door open-data platform copy | latest 2026-07 = 97939.0 百萬美元 | on the year 61.85% | three-month average 56.16% | z 2.22 | 511 months held | 5 months behind | stale True | refused ["ministry: HTTP Error 403: Forbidden"]
- `08:24:29` semiconductor production   door open-data platform copy | latest 2026-07 = 922787975.0  | on the year 50.98% | three-month average 43.99% | z 2.27 | 535 months held | 5 months behind | stale True | refused ["ministry: HTTP Error 403: Forbidden"]
- `08:24:29` semiconductor inventory    door open-data platform copy | latest 2026-07 = 607702763.0  | on the year 78.02% | three-month average 67.81% | z 1.73 | 535 months held | 5 months behind | stale True | refused ["ministry: HTTP Error 403: Forbidden"]
- `08:24:29` ✅ export orders read: 511 months to 2026-07, newest US$97939.0 million
- `08:24:29` ✅ electronic-components production read: 535 months to 2026-07
- `08:24:29` ✅ each carries its sixty-month history for the canary grid
- `08:24:29` last six export-order months: [('2026-02', 63877.0), ('2026-03', 91125.0), ('2026-04', 87449.0), ('2026-05', 89475.0), ('2026-06', 95262.0), ('2026-07', 97939.0)]
- `08:24:29` last six production months:  [('2026-02', 652455506.0), ('2026-03', 816473894.0), ('2026-04', 797517399.0), ('2026-05', 855718330.0), ('2026-06', 903040005.0), ('2026-07', 922787975.0)]
- `08:24:29` read: export orders 'EXPANDING — global tech demand firm' | production 'UP-LEG — chip cycle expanding'
- `08:24:29` headline: Taiwan export orders 56.16% YoY (3mma), semiconductor production 43.99% YoY — the global tech supply chain's forward pulse. STALE: the newest month is 5 months old (2026-07).
- `08:24:29` document: 8,311 bytes
## B. what its readers take

- `08:24:29` canary grid: feed:taiwan-moea:export_orders.history (60 rows) and semiconductor.production.history (60 rows), read as year on year over 12 months
- `08:24:29` APAC flows / bottleneck engine: export_orders.yoy_3mma_pct 56.16, semiconductor.production.yoy_3mma_pct 43.99, inventory.yoy_pct 78.02, as of 2026-07
- `08:24:29` causal graph: semiconductor.production.yoy_pct 50.98
## C. the national statistics database: a first look for a fresher door

- `08:24:30` https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=engmain -> 200 | text/html; charset=utf-8 | 34,467 bytes
- `08:24:30` function ids named on the page (2): ['defjsplink', 'queryfld']
- `08:24:30` link texts that speak of orders, industry, trade or an interface: ["National Statistics, R.O.C.(Taiwan)", ""]
- `08:24:31` ?k=api -> 200 | text/html; charset=utf-8 | 66 bytes |  |   重新點選  
- `08:24:32` ?sys=100&funid=defjsptgl -> 200 | text/html; charset=utf-8 | 72 bytes |  |   重新點選  
- `08:24:33` ?sys=100&funid=dgmaind -> 200 | text/html; charset=utf-8 | 25,957 bytes | 國民所得及經濟成長統計資料庫 |                                                                                                             國民所得及經濟成長統計資料庫                                                  body {          font-size: 0
- `08:24:34` ?sdmx/A093102010/1+2.1.M/&startTime=2025-M1&endTime=2026-M12 -> 200 | application/json; charset=utf-8 | 969 bytes |  | {"meta":{"id": "3nIHIQ4xVFZ9WaO1wW1sZmdcNRg=","test":false,"prepared":"2026-12-07 16:24:34 3051","sender":{"id":"dgbas","name":"行政院主計總處"},"links":[{"href":"https://nstatdb.dgbas.gov.tw/dgbasall/webMai
## verdict

- `08:24:34` ✅ the repaired engine reads both files; nothing written

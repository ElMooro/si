- `04:37:54` log: BLS 99 series 1990-2026
- `04:37:54` log: BLS 7 series 1939-1989
**Status:** success  
**Duration:** 28.5s  
**Finished:** 2026-12-31T04:38:10+00:00  

## Log
- `04:37:54` log: series 99, recession months 2064, S&P months 1872, 10 s
- `04:37:54` log: wrote 119268 bytes; US employers lost 6k jobs in 2026-11 (3-month average +47k). Unemployment 4.0%. 61% of industries added jobs over 3 months. Most added in a year: Ambulatory health care (+158k); most lost: Insurance (-77k).
- `04:37:54` log: REPORT RequestId: 7bb457f2-d8f8-4ac0-918a-6cb3a4500366	Duration: 11340.78 ms	Billed Duration: 11493 ms	Memory Size: 1024 MB	Max Memory Used: 113 MB	Init Duration: 151.73 ms	
- `04:37:54` run in 12 s: {"engine": "justhodl-jobs-breakdown", "version": "1.0.0", "at": "2026-12-31T04:37:43+00:00", "stamp": "4557105b0dd4bac2", "doc_bytes": 119268, "newest": "2026-11", "elapsed_seconds": 11.3, "ok": true}
- `04:37:54` read: US employers lost 6k jobs in 2026-11 (3-month average +47k). Unemployment 4.0%. 61% of industries added jobs over 3 months. Most added in a year: Ambulatory health care (+158k); most lost: Insurance (-77k).
- `04:37:54` newest 2026-11 counts {'items': 91, 'leaves': 67}
- `04:37:54` row {"c": "CES0000000001", "n": "Total nonfarm payrolls", "m": "2026-11", "v": 159209.0, "m1": -6.0, "m3": 47.0, "y1": 760.0, "y1p": 0.48}
- `04:37:54` row {"c": "CES0500000001", "n": "Private payrolls", "m": "2026-11", "v": 135892.0, "m1": 6.0, "m3": 56.0, "y1": 802.0, "y1p": 0.59}
- `04:37:54` row {"c": "CES0600000001", "n": "Goods-producing", "m": "2026-11", "v": 21676.0, "m1": 21.0, "m3": 21.7, "y1": 199.0, "y1p": 0.93}
- `04:37:54` row {"c": "CES0800000001", "n": "Private service-providing", "m": "2026-11", "v": 114216.0, "m1": -15.0, "m3": 34.3, "y1": 603.0, "y1p": 0.53}
- `04:37:54` row {"c": "CES1000000001", "n": "Mining and logging", "m": "2026-11", "v": 607.0, "m1": 0.0, "m3": -0.3, "y1": 2.0, "y1p": 0.33}
- `04:37:54` other [{"c": "CES0500000003", "n": "Average hourly pay, all private workers", "k": "pay", "m": "2026-11", "v": 38.1, "prev": 38.02, "y1": 37.0, "yoy": 2.97, "ann3": 3.65}, {"c": "CES0500000008", "n": "Average hourly pay, production and nonsupervisory", "k": "pay", "m": "2026-11", "v": 32.86, "prev": 32.78, "y1": 31.79, "yoy": 3.37, "ann3": 3.86}, {"c": "CES0500000002", "n": "Average weekly hours, all private workers", "k": "hours", "m": "2026-11", "v": 34.4, "prev": 34.4, "y1": 34.3}, {"c": "CES0500000007", "n": "Average weekly hours, production and nonsupervisory", "k": "hours", "m": "2026-11", "v": 33.8, "prev": 33.8, "y1": 33.8}, {"c": "LNS14000000", "n": "Unemployment rate", "k": "rate", "m": "2026-11", "v": 4.0, "prev": 4.1, "y1": 4.5, "rise": -0.03, "low12": 4.0}, {"c": "LNS13327709", "n": "Unemployment rate including the underemployed (U-6)", "k": "rate", "m": "2026-11", "v": 7.5, "prev
- `04:37:54` breadth [['2026-09', 61.2, 52.2], ['2026-10', 68.7, 62.7], ['2026-11', 61.2, 52.2]] years [{'y': 2023, 'jobs': 2515, 'b3': 66.5}, {'y': 2024, 'jobs': 1459, 'b3': 52.1}, {'y': 2025, 'jobs': 116, 'b3': 47.1}] revisions []
- `04:37:54` test {"early": {"from": "1990-04", "to": "2007-12", "on_n": 37, "on_rec": 14, "on_sn": 53, "on_fall": 38, "off_n": 160, "off_rec": 14, "off_sn": 160, "off_fall": 13}, "late": {"from": "2008-01", "to": "2025-11", "on_n": 20, "on_rec": 0, "on_sn": 39, "on_fall": 31, "off_n": 175, "off_rec": 7, "off_sn": 176, "off_fall": 16}, "verdict": "no edge", "verdict_fall": "held up in both periods", "rule": {"narrow": 50.0, "ahead": 12, "split": "2008-01"}}
- `04:37:54` ✅ jobs breakdown read back: 91 industries, 440 breadth months, newest 2026-11
- `04:37:54` installing playwright
- `04:38:07` desktop {"rows":91,"first":"CES0000000001","line":1,"breadth":1,"pay":8,"years":86,"test":2,"tiles":"Jobs added, Nov 2026-6k3-month average +47kUnemployment rate4.0%a year ago 4.5%; 3-month average -0.03 above its 12-month lowHourly pay, on a year3.0%last 3 months at an annual rate 3.6%Industries hiring61%with more jobs than 3 months beforeJobs added in a year+760k0.5%; a year ago 0.2%","read":"US employers lost 6k jobs in 2026-11 (3-month average +47k). Unemployment 4.0%. 61% of industries added jobs over 3 months. Most added in a year: Ambulatory health care (+158k); most lost: Insurance (-77k).","status":"BLS figures to Nov 2026 · 91 industries · built 2026-12-31 04:37 UTC","nan":false,"wide":0}
- `04:38:07` ✅ desktop: 91 industries, 8 pay rows, 86 years
- `04:38:08` ✅ desktop: hospitals pressed, whole span drawn (CES6562200001 | Hospitals since 199610 yearsall | 1)
- `04:38:09` phone {"rows":91,"first":"CES0000000001","line":1,"breadth":1,"pay":8,"years":86,"test":2,"tiles":"Jobs added, Nov 2026-6k3-month average +47kUnemployment rate4.0%a year ago 4.5%; 3-month average -0.03 above its 12-month lowHourly pay, on a year3.0%last 3 months at an annual rate 3.6%Industries hiring61%with more jobs than 3 months beforeJobs added in a year+760k0.5%; a year ago 0.2%","read":"§1US employers lost 6k jobs in 2026-11 (3-month average +47k). Unemployment 4.0%. 61% of industries added jobs over 3 months. Most added in a year: Ambulatory health care (+158k); most lost: Insurance (-77k).","status":"BLS figures to Nov 2026 · 91 industries · built 2026-12-31 04:37 UTC","nan":false,"wide":921}
- `04:38:09` ✅ phone: 91 industries, 8 pay rows, 86 years
- `04:38:10` ✅ phone: hospitals pressed, whole span drawn (CES6562200001 | Hospitals since 199610 yearsall | 1)
- `04:38:10` ⚠ phone: page is 921 px wider than the screen
- `04:38:10` ✅ jobs breakdown live

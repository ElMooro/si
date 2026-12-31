- `03:40:21` log: growth areas 53, inflation rows 63, stock indexes 31 in 3 s
- `03:40:21` log: wrote 36809 bytes; The US economy grew 2.3% on a year to 2026 Q3 (4.2% annualised in the quarter). The G20 grew 3.3%. Fastest: India 8.1%; slowest: Saudi Arabia -3.5%. Shrinking two quarters in a row: France, Argentina, Iceland.
**Status:** success  
**Duration:** 20.6s  
**Finished:** 2026-12-31T03:40:37+00:00  

## Log
- `03:40:21` log: REPORT RequestId: a795be4f-f201-4642-99b7-4034d4b247d8	Duration: 2983.32 ms	Billed Duration: 3135 ms	Memory Size: 1024 MB	Max Memory Used: 144 MB	Init Duration: 150.99 ms	
- `03:40:21` run in 3 s: {"engine": "justhodl-world-growth", "version": "1.0.0", "at": "2026-12-31T03:40:18+00:00", "stamp": "e1450d7ca72bdd01", "doc_bytes": 36809, "newest": "2026-Q3", "elapsed_seconds": 2.9, "ok": true}
- `03:40:21` read: The US economy grew 2.3% on a year to 2026 Q3 (4.2% annualised in the quarter). The G20 grew 3.3%. Fastest: India 8.1%; slowest: Saudi Arabia -3.5%. Shrinking two quarters in a row: France, Argentina, Iceland.
- `03:40:21` newest 2026-Q3 counts {'countries': 45, 'recession': 3, 'with_stock': 29}
- `03:40:21` row {"a": "USA", "n": "United States", "q": "2026-Q3", "qq": 1.046, "yy": 2.283, "cpi": 3.68, "real": 0.19, "stock12": 7.14}
- `03:40:21` row {"a": "G20", "n": "G20 (world)", "q": "2026-Q3", "qq": 1.0, "yy": 3.3, "cpi": null, "real": null, "stock12": null}
- `03:40:21` row {"a": "EA", "n": "Euro area", "q": "2026-Q3", "qq": 0.391, "yy": 1.286, "cpi": 3.65, "real": -1.15, "stock12": null}
- `03:40:21` row {"a": "G7", "n": "G7", "q": "2026-Q3", "qq": 0.594, "yy": 1.693, "cpi": null, "real": null, "stock12": null}
- `03:40:21` row {"a": "OECD", "n": "OECD", "q": "2026-Q3", "qq": 0.6, "yy": 1.9, "cpi": null, "real": null, "stock12": null}
- `03:40:21` row {"a": "IND", "n": "India", "q": "2026-Q3", "qq": 1.968, "yy": 8.077, "cpi": 6.08, "real": -0.58, "stock12": -4.02}
- `03:40:21` stale ['Russia'] years [{'y': 2023, 'n': 45, 'mid': 1.15, 'rec': 29, 'g20': 3.34}, {'y': 2024, 'n': 45, 'mid': 1.55, 'rec': 13, 'g20': 3.31}, {'y': 2025, 'n': 45, 'mid': 1.88, 'rec': 4, 'g20': 3.43}]
- `03:40:21` test {"early": {"from": "2006-Q3", "to": "2015-Q4", "n": 38, "areas": 28, "fast": 2.21, "slow": 2.94, "fast_beat": 47, "gap": -0.73}, "late": {"from": "2016-Q1", "to": "2026-Q1", "n": 41, "areas": 30, "fast": 4.65, "slow": 7.25, "fast_beat": 37, "gap": -2.6}, "verdict": "no edge", "rule": {"ahead_months": 6, "lag_days": 75, "split": "2016-Q1"}}
- `03:40:21` ✅ world growth read back: 45 countries, 45 with inflation, newest 2026-Q3
- `03:40:21` installing playwright
- `03:40:33` desktop {"rows":49,"first":"USA","line":1,"dots":44,"years":36,"test":2,"tiles":"US growth on a year, 2026 Q32.3%quarter at an annual rate 4.3%; average since 1996 2.5%G20 (world)3.3%a year ago 3.5%Euro area1.3%quarter at an annual rate 1.6%Shrinking two quarters in a row3 of 45countries in the latest figuresUS real policy rate+0.2inflation 3.7%","read":"The US economy grew 2.3% on a year to 2026 Q3 (4.2% annualised in the quarter). The G20 grew 3.3%. Fastest: India 8.1%; slowest: Saudi Arabia -3.5%. Shrinking two quarters in a row: France, Argentina, Iceland.","status":"OECD figures to 2026 Q3 · 45 countries · built 2026-12-31 03:40 UTC","nan":false,"wide":0}
- `03:40:33` ✅ desktop: 49 countries, 44 dots, 36 years
- `03:40:34` ✅ desktop: India pressed, whole span drawn (IND | India: real GDP growth, % since 199610 yearsall | 1)
- `03:40:36` phone {"rows":49,"first":"USA","line":1,"dots":44,"years":36,"test":2,"tiles":"US growth on a year, 2026 Q32.3%quarter at an annual rate 4.3%; average since 1996 2.5%G20 (world)3.3%a year ago 3.5%Euro area1.3%quarter at an annual rate 1.6%Shrinking two quarters in a row3 of 45countries in the latest figuresUS real policy rate+0.2inflation 3.7%","read":"§7The US economy grew 2.3% on a year to 2026 Q3 (4.2% annualised in the quarter). The G20 grew 3.3%. Fastest: India 8.1%; slowest: Saudi Arabia -3.5%. Shrinking two quarters in a row: France, Argentina, Iceland.","status":"OECD figures to 2026 Q3 · 45 countries · built 2026-12-31 03:40 UTC","nan":false,"wide":0}
- `03:40:36` ✅ phone: 49 countries, 44 dots, 36 years
- `03:40:37` ✅ phone: India pressed, whole span drawn (IND | India: real GDP growth, % since 199610 yearsall | 1)
- `03:40:37` ✅ world growth live

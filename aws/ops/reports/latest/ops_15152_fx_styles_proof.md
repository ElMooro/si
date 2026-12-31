- `17:22:07` log: currencies 64, long 27, 50 s
- `17:22:07` log: wrote 171039 bytes; The dollar stands 6% above its ten-year average in real terms (rank 96 of 100 in its history since 1994). 19% of currencies are 10% or more dear, 3% 10% or more cheap. Dearest: Colombia (30% above); cheapest: Japan (21% below).
**Status:** failure  
**Duration:** 512.3s  
**Finished:** 2026-12-31T17:22:45+00:00  

## Error

```
SystemExit: 1
```

## Log
- `17:22:07` log: REPORT RequestId: b3a02a46-d6b5-4cbc-ab0e-344131760c48	Duration: 49999.34 ms	Billed Duration: 50162 ms	Memory Size: 1024 MB	Max Memory Used: 130 MB	Init Duration: 161.81 ms	
- `17:22:07` run in 50 s: {"engine": "justhodl-fx-value", "version": "1.1.0", "at": "2026-12-31T17:21:17+00:00", "stamp": "16a9e222ba602ab1", "doc_bytes": 171039, "newest": "2026-11", "elapsed_seconds": 50.0, "ok": true}
- `17:22:07` read: The dollar stands 6% above its ten-year average in real terms (rank 96 of 100 in its history since 1994). 19% of currencies are 10% or more dear, 3% 10% or more cheap. Dearest: Colombia (30% above); cheapest: Japan (21% below).
- `17:22:07` newest 2026-11 counts {'currencies': 64, 'long': 27, 'dear10': 12, 'cheap10': 2}
- `17:22:07` row {"c": "US", "n": "United States", "m": "2026-11", "v": 109.43, "since": "1994-01", "gap_all": 15.25, "gap10": 6.4, "gap10_1y": 6.11, "z10": 1.14, "pct": 96, "real12": 1.31, "nom12": 0.56, "nom36": -0.05, "low": 78.42, "high": 114.5}
- `17:22:07` row {"c": "XM", "n": "Euro area", "m": "2026-11", "v": 100.6, "since": "1994-01", "gap_all": -3.58, "gap10": 0.31, "gap10_1y": 3.99, "z10": 0.13, "pct": 31, "real12": -2.97, "nom12": -3.1, "nom36": 1.46, "low": 88.06, "high": 118.04}
- `17:22:07` row {"c": "CO", "n": "Colombia", "m": "2026-11", "v": 140.52, "since": "1994-01", "gap_all": 21.67, "gap10": 29.98, "gap10_1y": 14.24, "z10": 2.61, "pct": 94, "real12": 16.44, "nom12": 12.83, "nom36": 21.71, "low": 83.28, "high": 148.65}
- `17:22:07` row {"c": "AR", "n": "Argentina", "m": "2026-11", "v": 150.33, "since": "1994-01", "gap_all": -35.47, "gap10": 23.34, "gap10_1y": 4.67, "z10": 1.58, "pct": 36, "real12": 18.75, "nom12": -7.66, "nom36": -77.07, "low": 90.76, "high": 519.14}
- `17:22:07` world [['2026-09', 2.8, 4.29, 19, 3], ['2026-10', 2.2, 5.9, 16, 3], ['2026-11', 1.6, 6.4, 19, 3]]
- `17:22:07` test {"early": {"from": "1974-01", "to": "2010-12", "n": 444, "per_month": 25.0, "cheap": 0.24, "dear": -1.57, "cheap_beat": 60, "gap": 1.81}, "late": {"from": "2011-01", "to": "2024-11", "n": 167, "per_month": 25.0, "cheap": -0.43, "dear": -0.61, "cheap_beat": 49, "gap": 0.18}, "verdict": "no edge", "rule": {"window": 120, "ahead": 24, "low": 20, "high": 80, "split": "2011-01", "basket": "narrow (27 economies, since 1964)"}}
- `17:22:07` ✅ currency valuation read back: 64 currencies, 275 world months, newest 2026-11
- `17:22:07` installing playwright
- `17:22:43` desktop {"rows":64,"first":"US","line":2,"world":635,"test":2,"x":0,"tiles":"US dollar, Nov 20266% dearagainst its ten-year average; rank 96 of 100Euro0% dearrank 31 of 10010% or more dear19%of currencies10% or more cheap3%of currenciesCurrencies6427 with history since 1964","read":"The dollar stands 6% above its ten-year average in real terms (rank 96 of 100 in its history since 1994). 19% of currencies are 10% or more dear, 3% 10% or more cheap. Dearest: Colombia (30% above); cheapest: Japan (21% below).","status":"BIS exchange rates to Nov 2026 · 64 currencies · built 2026-12-31 17:21 UTC","nan":false,"wide":0}
- `17:22:43` ✗ desktop: 64 currencies, 635 world months
- `17:22:45` phone {"rows":64,"first":"US","line":2,"world":635,"test":2,"x":0,"tiles":"US dollar, Nov 20266% dearagainst its ten-year average; rank 96 of 100Euro0% dearrank 31 of 10010% or more dear19%of currencies10% or more cheap3%of currenciesCurrencies6427 with history since 1964","read":"The dollar stands 6% above its ten-year average in real terms (rank 96 of 100 in its history since 1994). 19% of currencies are 10% or more dear, 3% 10% or more cheap. Dearest: Colombia (30% above); cheapest: Japan (21% below).","status":"BIS exchange rates to Nov 2026 · 64 currencies · built 2026-12-31 17:21 UTC","nan":false,"wide":0}
- `17:22:45` ✗ phone: 64 currencies, 635 world months
- `17:22:45` ✗ desktop; phone

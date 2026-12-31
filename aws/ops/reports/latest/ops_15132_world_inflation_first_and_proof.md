- `03:37:56` log: cpi areas 63, policy 49, fx 192 in 29 s
- `03:37:56` log: wrote 146280 bytes; US consumer prices rose 3.7% on a year to 2026-11; with the Fed's rate at 3.88%, the real policy rate is +0.2 points. Highest inflation: Argentina 33.0%. Highest real rate: Brazil +8.9; lowest: Thailand -2.1.
**Status:** success  
**Duration:** 39.1s  
**Finished:** 2026-12-31T03:38:04+00:00  

## Log
- `03:37:56` log: REPORT RequestId: 28e63537-d91b-47da-826d-bd6ce06b4038	Duration: 29920.73 ms	Billed Duration: 30069 ms	Memory Size: 2048 MB	Max Memory Used: 134 MB	Init Duration: 147.49 ms	
- `03:37:56` run in 30 s: {"engine": "justhodl-world-inflation", "version": "1.0.1", "at": "2026-12-31T03:37:27+00:00", "stamp": "5acc7cda7ebbb7f0", "doc_bytes": 146280, "newest": "2026-11", "elapsed_seconds": 29.9, "ok": true}
- `03:37:56` read: US consumer prices rose 3.7% on a year to 2026-11; with the Fed's rate at 3.88%, the real policy rate is +0.2 points. Highest inflation: Argentina 33.0%. Highest real rate: Brazil +8.9; lowest: Thailand -2.1.
- `03:37:56` newest 2026-11 counts {'areas': 63, 'with_rate': 59}
- `03:37:56` row {"a": "US", "n": "United States", "m": "2026-11", "cpi": 3.68, "rate": 3.875, "real": 0.19, "fx12": 0.0}
- `03:37:56` row {"a": "XM", "n": "Euro area", "m": "2026-11", "cpi": 3.65, "rate": 2.5, "real": -1.15, "fx12": -5.81}
- `03:37:56` row {"a": "AR", "n": "Argentina", "m": "2026-10", "cpi": 33.0, "rate": null, "real": null, "fx12": -9.81}
- `03:37:56` row {"a": "TR", "n": "Türkiye", "m": "2026-11", "cpi": 30.08, "rate": 36.0, "real": 5.92, "fx12": -16.37}
- `03:37:56` row {"a": "DZ", "n": "Algeria", "m": "2026-10", "cpi": 9.42, "rate": null, "real": null, "fx12": -4.95}
- `03:37:56` row {"a": "PH", "n": "Philippines", "m": "2026-11", "cpi": 7.45, "rate": 5.5, "real": -1.95, "fx12": -7.98}
- `03:37:56` euro member {"a": "DE", "cpi": 2.61, "rate": 2.5, "real": -0.11}
- `03:37:56` euro member {"a": "FR", "cpi": 2.84, "rate": 2.5, "real": -0.34}
- `03:37:56` euro member {"a": "IT", "cpi": 5.4, "rate": 2.5, "real": -2.9}
- `03:37:56` test {"early": {"from": "1996-01", "to": "2008-12", "n": 156, "areas": 34, "high": -3.16, "low": 0.04, "high_beat": 38, "gap": -3.2}, "late": {"from": "2009-01", "to": "2025-11", "n": 203, "areas": 38, "high": -2.5, "low": -2.75, "high_beat": 51, "gap": 0.25}, "verdict": "no edge", "rule": {"ahead_months": 12, "split": "2009-01", "third": true}}
- `03:37:56` ✅ world inflation read back: 63 countries, 59 with a rate, newest 2026-11
- `03:37:56` installing playwright
- `03:38:01` desktop {"rows":63,"first":"US","line":3,"real":38,"years":66,"test":2,"tiles":"US inflation, Nov 20263.7%a year ago 2.7%; average since 1996 2.6%US real policy rate+0.2Fed rate 3.88% less inflation; a year ago 1.1Euro area inflation3.6%ECB rate 2.50%; real -1.1Real rates below zero10 of 34countries with a policy rate (euro counted once)Middle country, Dec 20252.4%12% of countr","read":"US consumer prices rose 3.7% on a year to 2026-11; with the Fed's rate at 3.88%, the real policy rate is +0.2 points. Highest inflation: Argentina 33.0%. Highest real rate: Brazil +8.9; lowest: Thailand -2.1.","status":"BIS figures to Nov 2026 · 63 countries · built 2026-12-31 03:37 UTC","nan":false,"wide":0}
- `03:38:01` ✅ desktop: 63 countries, 38 real-rate bars, 66 years
- `03:38:02` ✅ desktop: Türkiye pressed, whole span drawn (TR | Türkiye: inflation, policy rate and real rate, % since 199610 yearsall | 3)
- `03:38:03` phone {"rows":63,"first":"US","line":3,"real":38,"years":66,"test":2,"tiles":"US inflation, Nov 20263.7%a year ago 2.7%; average since 1996 2.6%US real policy rate+0.2Fed rate 3.88% less inflation; a year ago 1.1Euro area inflation3.6%ECB rate 2.50%; real -1.1Real rates below zero10 of 34countries with a policy rate (euro counted once)Middle country, Dec 20252.4%12% of countr","read":"§1US consumer prices rose 3.7% on a year to 2026-11; with the Fed's rate at 3.88%, the real policy rate is +0.2 points. Highest inflation: Argentina 33.0%. Highest real rate: Brazil +8.9; lowest: Thailand -2.1.","status":"BIS figures to Nov 2026 · 63 countries · built 2026-12-31 03:37 UTC","nan":false,"wide":0}
- `03:38:03` ✅ phone: 63 countries, 38 real-rate bars, 66 years
- `03:38:04` ✅ phone: Türkiye pressed, whole span drawn (TR | Türkiye: inflation, policy rate and real rate, % since 199610 yearsall | 3)
- `03:38:04` ✅ world inflation live

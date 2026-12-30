- `22:37:53` log: wrote 17380 bytes; Real GDP grew at a 4.3% annual rate in 2026 Q3 (2.3% on a year). Core demand (final sales to private domestic buyers) 5.5%. Most added: consumer spending (+2.64 points); most taken away: net exports (-3.14). The Atlanta Fed's nowcast for 2026 Q4: 0.8%.
- `22:37:53` log: REPORT RequestId: 03722662-1abb-4888-a3ab-cfa44a5626fb	Duration: 10180.42 ms	Billed Duration: 10321 ms	Memory Size: 512 MB	Max Memory Used: 106 MB	Init Duration: 139.86 ms	
**Status:** success  
**Duration:** 34.7s  
**Finished:** 2026-12-30T22:38:17+00:00  

## Log
- `22:37:53` run in 11 s: {"engine": "justhodl-gdp-breakdown", "version": "1.0.0", "at": "2026-12-30T22:37:44+00:00", "stamp": "5fc076fdc8d7f786", "doc_bytes": 17380, "newest": "2026-Q3", "elapsed_seconds": 10.1, "ok": true}
- `22:37:54` read: Real GDP grew at a 4.3% annual rate in 2026 Q3 (2.3% on a year). Core demand (final sales to private domestic buyers) 5.5%. Most added: consumer spending (+2.64 points); most taken away: net exports (-3.14). The Atlanta Fed's nowcast for 2026 Q4: 0.8%.
- `22:37:54` newest 2026-Q3 gdp {'q': '2026-Q3', 'v': 4.3, 'yoy': 2.3, 'prev': 2.2, 'long': 2.61, 'neg_last8': 0}
- `22:37:54` row {"c": "DPCERY2Q224SBEA", "n": "Consumer spending", "q": "2026-Q3", "v": 2.64, "avg4": 1.73, "long": 1.86}
- `22:37:54` row {"c": "DGDSRY2Q224SBEA", "n": "Goods", "q": "2026-Q3", "v": 0.99, "avg4": 0.58, "long": 0.81}
- `22:37:54` row {"c": "DDURRY2Q224SBEA", "n": "Durable goods", "q": "2026-Q3", "v": 0.33, "avg4": 0.28, "long": 0.44}
- `22:37:54` row {"c": "DNDGRY2Q224SBEA", "n": "Nondurable goods", "q": "2026-Q3", "v": 0.66, "avg4": 0.29, "long": 0.36}
- `22:37:54` row {"c": "DSERRY2Q224SBEA", "n": "Services", "q": "2026-Q3", "v": 1.65, "avg4": 1.15, "long": 1.05}
- `22:37:54` row {"c": "A007RY2Q224SBEA", "n": "Fixed investment", "q": "2026-Q3", "v": 1.98, "avg4": 1.16, "long": 0.64}
- `22:37:54` test {"early": {"from": "1948-Q1", "n": 192, "gdp_then_gdp": 0.344, "core_then_gdp": 0.423}, "late": {"from": "1996-Q1", "n": 122, "gdp_then_gdp": -0.174, "core_then_gdp": -0.096}, "verdict": "no edge"}
- `22:37:54` ✅ GDP breakdown read back: 20 parts, newest 2026-Q3
- `22:37:54` installing playwright
- `22:38:12` desktop {"rows":20,"bars":40,"line":1,"growth":5,"years":96,"test":2,"tiles":"Real GDP, 2026 Q34.3%annual rate; 2.3% on a year; average since 1996 2.6%Core demand5.5%final sales to private domestic buyers; last 4 quarters 3.4%Income side (GDI)4.6%GDP less GDI -0.3 pointsNowcast0.8%Atlanta Fed GDPNow for 2026 Q4Quarters shrinking0 of 8the last two years","read":"Real GDP grew at a 4.3% annual rate in 2026 Q3 (2.3% on a year). Core demand (final sales to private domestic buyers) 5.5%. Most added: consumer spending (+2.64 points); most taken away: net exports (-3.14). The Atlanta Fed's nowcast for 2026 Q4: 0.8%.","status":"BEA figures to 2026 Q3 · built 2026-12-30 22:37 UTC","nan":false,"wide":0}
- `22:38:12` ✅ desktop: 20 parts, 40 quarters stacked, 96 years
- `22:38:13` ✅ desktop: net exports pressed, whole span drawn (A019RY2Q224SBEA | Net exports: contribution to growth each quarter, points (line: 4-quarter average) | 318)
- `22:38:16` phone {"rows":20,"bars":40,"line":1,"growth":5,"years":96,"test":2,"tiles":"Real GDP, 2026 Q34.3%annual rate; 2.3% on a year; average since 1996 2.6%Core demand5.5%final sales to private domestic buyers; last 4 quarters 3.4%Income side (GDI)4.6%GDP less GDI -0.3 pointsNowcast0.8%Atlanta Fed GDPNow for 2026 Q4Quarters shrinking0 of 8the last two years","read":"§8Real GDP grew at a 4.3% annual rate in 2026 Q3 (2.3% on a year). Core demand (final sales to private domestic buyers) 5.5%. Most added: consumer spending (+2.64 points); most taken away: net exports (-3.14). The Atlanta Fed's nowcast for 2026 Q4: 0.8%.","status":"BEA figures to 2026 Q3 · built 2026-12-30 22:37 UTC","nan":false,"wide":0}
- `22:38:16` ✅ phone: 20 parts, 40 quarters stacked, 96 years
- `22:38:17` ✅ phone: net exports pressed, whole span drawn (A019RY2Q224SBEA | §3Net exports: contribution to growth each quarter, points (line: 4-quarter average) | 318)
- `22:38:17` ✅ GDP breakdown live

- `22:31:09` log: wrote 241293 bytes; Consumer prices rose 3.7% in the year to November 2026; core (less food and energy) 2.9%. Over the last 3 months core ran at 3.6% a year. Shelter 3.7%, services less shelter 3.5%. 21 of 53 items rose faster than 4% a year; 53% are speeding up.
- `22:31:09` log: REPORT RequestId: 332374e9-eefc-4998-ae17-630606ef5745	Duration: 24078.85 ms	Billed Duration: 24230 ms	Memory Size: 1024 MB	Max Memory Used: 119 MB	Init Duration: 151.04 ms	
**Status:** success  
**Duration:** 46.2s  
**Finished:** 2026-12-30T22:31:30+00:00  

## Log
- `22:31:09` run in 25 s: {"engine": "justhodl-inflation-breakdown", "version": "1.0.0", "at": "2026-12-30T22:30:46+00:00", "stamp": "bf41a4a9b989d46c", "doc_bytes": 241293, "newest": "2026-11", "bls_calls": 12, "elapsed_seconds": 24.0, "ok": true}
- `22:31:10` read: Consumer prices rose 3.7% in the year to November 2026; core (less food and energy) 2.9%. Over the last 3 months core ran at 3.6% a year. Shelter 3.7%, services less shelter 3.5%. 21 of 53 items rose faster than 4% a year; 53% are speeding up.
- `22:31:10` newest 2026-11 counts {'items': 87, 'leaves': 54}
- `22:31:10` row {"c": "SA0", "n": "All items", "month": "2026-11", "yoy": 3.68, "m3": 3.72, "pct": 85}
- `22:31:10` row {"c": "SA0L1E", "n": "Core: all items less food and energy", "month": "2026-11", "yoy": 2.89, "m3": 3.56, "pct": 85}
- `22:31:10` row {"c": "SASL2RS", "n": "Services less rent of shelter (supercore)", "month": "2026-11", "yoy": 3.49, "m3": 4.03, "pct": 68}
- `22:31:10` row {"c": "SAH1", "n": "Shelter", "month": "2026-11", "yoy": 3.67, "m3": 4.5, "pct": 80}
- `22:31:10` row {"c": "SACL1E", "n": "Goods less food and energy", "month": "2026-11", "yoy": 0.69, "m3": 1.2, "pct": 66}
- `22:31:10` row {"c": "SASLE", "n": "Services less energy", "month": "2026-11", "yoy": 3.58, "m3": 4.26, "pct": 81}
- `22:31:10` row {"c": "SAF1", "n": "Food", "month": "2026-11", "yoy": 3.38, "m3": 4.25, "pct": 75}
- `22:31:10` row {"c": "SA0E", "n": "Energy", "month": "2026-11", "yoy": 13.92, "m3": 4.49, "pct": 75}
- `22:31:10` test {"early": {"from": "1977-04", "n": 273, "base_up": 43, "n_wide": 35, "up_after_wide": 49, "n_narrow": 72, "down_after_narrow": 68, "to": "1999-12"}, "late": {"from": "2000-01", "n": 314, "base_up": 43, "n_wide": 53, "up_after_wide": 55, "n_narrow": 50, "down_after_narrow": 80, "to": "2026-11"}, "wide": "no edge", "narrow": "held up in both periods", "verdict": "only the narrow side held up", "rule": {"wide": 60, "narrow": 40, "ahead_months": 6, "split": "2000-01"}}
- `22:31:10` ✅ inflation breakdown read back: 87 items, newest 2026-11
- `22:31:10` installing playwright
- `22:31:27` desktop {"rows":87,"first":"SA0","line":2,"breadth":2,"gauges":7,"years":49,"test":2,"hot":12,"tiles":"All items3.7%on a year to 2026-11; 3 months at an annual rate 3.7%; a year earlier 2.7%Core (less food and energy)2.9%on a year to 2026-11; 3 months at an annual rate 3.6%; a year earlier 2.6%Services less shelter3.5%on a year to 2026-11; 3 months at an annual rate 4.0%; a year earlier 3.5%Shelter3.","read":"Consumer prices rose 3.7% in the year to November 2026; core (less food and energy) 2.9%. Over the last 3 months core ran at 3.6% a year. Shelter 3.7%, services less shelter 3.5%. 21 of 53 items rose faster than 4% a year; 53% are speeding up.","status":"BLS figures to 2026-11 · 87 items · built 2026-12-30 22:30 UTC","nan":false,"wide":0}
- `22:31:27` ✅ desktop: 87 items (first SA0), 7 gauges, 49 years
- `22:31:28` ✅ desktop: shelter pressed, median CPI picked (SAH1 | Shelter: change on a year since 1977 | 2 | Median CPI)
- `22:31:29` phone {"rows":87,"first":"SA0","line":2,"breadth":2,"gauges":7,"years":49,"test":2,"hot":12,"tiles":"All items3.7%on a year to 2026-11; 3 months at an annual rate 3.7%; a year earlier 2.7%Core (less food and energy)2.9%on a year to 2026-11; 3 months at an annual rate 3.6%; a year earlier 2.6%Services less shelter3.5%on a year to 2026-11; 3 months at an annual rate 4.0%; a year earlier 3.5%Shelter3.","read":"Consumer prices rose 3.7% in the year to November 2026; core (less food and energy) 2.9%. Over the last 3 months core ran at 3.6% a year. Shelter 3.7%, services less shelter 3.5%. 21 of 53 items rose faster than 4% a year; 53% are speeding up.","status":"BLS figures to 2026-11 · 87 items · built 2026-12-30 22:30 UTC","nan":false,"wide":0}
- `22:31:29` ✅ phone: 87 items (first SA0), 7 gauges, 49 years
- `22:31:30` ✅ phone: shelter pressed, median CPI picked (SAH1 | Shelter: change on a year since 1977 | 2 | Median CPI)
- `22:31:30` ✅ inflation breakdown live

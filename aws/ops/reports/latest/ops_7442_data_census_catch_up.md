# 7442 - data census catch-up run

**Status:** success  
**Duration:** 139.8s  
**Finished:** 2026-12-11T17:19:52+00:00  

## Data

| artifacts | paths | truncated |
|---|---|---|
| 1246 | 182858 | 0 |

## Log
- `17:17:33` deployed 2026-12-11T17:13:57.000+0000
- `17:19:52` invoke 139s error=None payload={"ok": true, "artifacts": 1246, "artifacts_fresh_48h": 896, "artifacts_truncated_by_time_budget": 0, "artifacts_stale": 60, "scalar_paths": 182858, "parse_errors": 4, "mislabels": 794, "conflicts": 51, "gap_candidates": 14}
- `17:19:52` marker data-census v2.4 published-level listing generated 2026-12-11T17:17:33.976053+00:00 elapsed 137.5s
- `17:19:52` totals {"artifacts": 1246, "artifacts_fresh_48h": 896, "artifacts_truncated_by_time_budget": 0, "artifacts_stale": 60, "scalar_paths": 182858, "parse_errors": 4}
- `17:19:52` mislabel candidates 40, measure conflicts 40, gap-fill candidates 14, metric directory 1200, sources 23
- `17:19:52`   mislabel: {"value": 1619.0, "n_occurrences": 12, "countries_claimed": ["US", "WW"], "paths": [{"artifact": "data/tradingview.json", "path": "symbols[RRPONTSYD].evidence.definition.bytes", "countries": [], "measures": [], "name": null, "pulled_from": "fred", "live": true, "engine": "justhodl-tradingview"}, {"a
- `17:19:52`   mislabel: {"value": 139.0, "n_occurrences": 12, "countries_claimed": ["NO", "US"], "paths": [{"artifact": "data/tradingview.json", "path": "symbols[PALLFNFINDEXQ].provider_history_count", "countries": [], "measures": [], "name": null, "pulled_from": "fred:PALLFNFINDEXQ", "live": true, "engine": "justhodl-trad
- `17:19:52`   mislabel: {"value": 4.37, "n_occurrences": 12, "countries_claimed": ["CN", "PE", "WW"], "paths": [{"artifact": "data/tradingview.json", "path": "symbols[US03MY].prev", "countries": [], "measures": [], "name": null, "pulled_from": "fred:DGS3MO", "live": true, "engine": "justhodl-tradingview"}, {"artifact": "da
- `17:19:52`   mislabel: {"value": 67.03, "n_occurrences": 12, "countries_claimed": ["CL", "WW"], "paths": [{"artifact": "data/tradingview.json", "path": "symbols[EEM].superseded_legacy_measurement.value", "countries": [], "measures": [], "name": null, "pulled_from": "fmp", "live": true, "engine": "justhodl-tradingview"}, {
- `17:19:52`   mislabel: {"value": -2.74, "n_occurrences": 12, "countries_claimed": ["CH", "WW"], "paths": [{"artifact": "data/tradingview.json", "path": "symbols[IAI].change", "countries": [], "measures": [], "name": null, "pulled_from": "fmp:IAI", "live": false, "engine": "justhodl-tradingview"}, {"artifact": "data/breadt
- `17:19:52` ✅ catalog has 1246 documents and 182858 values
